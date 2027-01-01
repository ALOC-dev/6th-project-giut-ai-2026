import asyncio
from datetime import date, datetime, timedelta
import io
import json
from types import SimpleNamespace

import pytest

from config.settings import settings
from llm.prompts import (
    CONTEST_IMAGE_PROMPT,
    CONTEST_PROMPTS,
    FIELD_DESCRIPTIONS,
    UOS_PROMPTS,
    UOS_TEXT_PROMPT,
)
from services.batch import jobs as batch_jobs
from services.batch import request_lines
from services.pipeline import collection
from sources import SOURCES, find_source_by_url, get_source
from sources.base import Source
from sources import contest_korea, uos
from sources.contest_korea import _last_str_nos
from storage import collector_state

RUN_AT = datetime(2026, 11, 29, 12, tzinfo=settings.TIMEZONE)


# ---------- 레지스트리 ----------


@pytest.mark.parametrize(
    ("url", "name"),
    [
        ("https://www.uos.ac.kr/korNotice/view.do?seq=1", "uos"),
        ("https://uos.ac.kr/x", "uos"),
        ("https://www.contestkorea.com/sub/view.php?str_no=1", "contest_korea"),
        ("https://example.com/uos.ac.kr", None),
        ("https://notuos.ac.kr/", None),
    ],
)
def test_find_source_by_url(url, name):
    source = find_source_by_url(url)
    assert (source.name if source else None) == name


def test_source_prompts():
    assert get_source("uos").prompts is UOS_PROMPTS
    assert get_source("contest_korea").prompts is CONTEST_PROMPTS
    assert UOS_PROMPTS.get("text") == (UOS_TEXT_PROMPT, settings.UOS_TEXT_CACHE_KEY)
    assert CONTEST_PROMPTS.get("image") == (
        CONTEST_IMAGE_PROMPT,
        settings.IMAGE_CACHE_KEY,
    )
    assert all(name == source.name for name, source in SOURCES.items())


# ---------- 콘테스트코리아 ----------


def test_contest_korea_last_str_nos_default_and_saved():
    start = datetime(2026, 11, 29, tzinfo=settings.TIMEZONE)
    assert _last_str_nos(None, start) == {
        "contest": 202611290000,
        "activity": 202611290000,
    }
    assert _last_str_nos({"contest": 202611280005, "activity": "x"}, start) == {
        "contest": 202611280005,
        "activity": 202611290000,
    }


def _contest_korea_page(**fields):
    page = {key: None for key in FIELD_DESCRIPTIONS}
    page.update(
        source_url="https://www.contestkorea.com/sub/view.php?str_no=202611290007",
        main_image_link="main.png",
        detail_image_links=["d.png"],
        urls=[],
        full_text="본문",
    )
    page.update(fields)
    return page


def test_contest_korea_build_request():
    source = get_source("contest_korea")
    custom_id, context, text = source.build_request(
        3, _contest_korea_page(title="제목")
    )
    assert custom_id == "contest_korea-202611290007"
    assert context["prefilled"] == {"title": "제목"}
    assert "title" not in context["keys"]
    assert context["images"] == ["main.png", "d.png"]
    assert text == "본문"

    # 본문이 없으면 텍스트 요청 없음
    _, _, text = source.build_request(3, _contest_korea_page(full_text=""))
    assert text is None


# ---------- 수집 상태 ----------


class FakeS3:
    def __init__(self, body=None):
        self.body = body
        self.put = None

    def get_object(self, Bucket, Key):
        return {"Body": io.BytesIO(json.dumps(self.body).encode("utf-8"))}

    def put_object(self, Bucket, Key, Body, ContentType):
        self.put = json.loads(Body)


def test_save_collector_state_keeps_other_sites(monkeypatch):
    s3 = FakeS3({"contest_korea": {"contest": 1, "activity": 2}})
    monkeypatch.setattr(collector_state, "s3_client", s3)

    collector_state.save_collector_state({"new_site": {"cursor": 5}})
    assert s3.put == {
        "contest_korea": {"contest": 1, "activity": 2},
        "new_site": {"cursor": 5},
    }


# ---------- 배치 제출 ----------


class FakeSource(Source):
    def __init__(self, name, pages=(), state=None, error=None, text="본문"):
        self.name = name
        self.pages = list(pages)
        self.state = state
        self.error = error
        self.text = text
        self.received_state = "not called"

    async def collect(self, start, end, state):
        self.received_state = state
        if self.error:
            raise self.error
        return self.pages, self.state

    def build_request(self, index, page):
        context = {"source_url": page["source_url"], "keys": ["summary"]}
        return f"{self.name}-{index}", context, self.text


@pytest.fixture
def fake_env(monkeypatch):
    env = SimpleNamespace(saved={}, lines=None, batches=[])

    class Files:
        async def create(self, file, purpose):
            env.lines = [json.loads(line) for line in file[1].decode().splitlines()]
            return SimpleNamespace(id="file-1")

    class Batches:
        async def create(self, **kwargs):
            env.batches.append(kwargs)
            return SimpleNamespace(id="batch-1")

        def list(self, limit=None):
            async def empty():
                return
                yield

            return empty()

    async def ensure(request_type):
        pass

    monkeypatch.setattr(
        batch_jobs, "client", SimpleNamespace(files=Files(), batches=Batches())
    )
    monkeypatch.setattr(batch_jobs, "ensure_batch_webhook", ensure)
    for module in (batch_jobs, collection):
        monkeypatch.setattr(
            module, "save_batch_context", lambda k, d: env.saved.__setitem__(k, d)
        )
    monkeypatch.setattr(
        batch_jobs, "load_batch_context_if_exists", lambda key: env.saved.get(key)
    )
    return env


def _use_sources(monkeypatch, *sources, saved_states=None):
    registry = {source.name: source for source in sources}
    monkeypatch.setattr(collection, "SOURCES", registry)
    monkeypatch.setattr(request_lines, "get_source", registry.__getitem__)
    monkeypatch.setattr(collection, "load_collector_state", lambda: saved_states or {})


def test_run_scheduled_collection_skips_failed_source(monkeypatch, fake_env):
    ok = FakeSource("ok", [{"source_url": "https://a"}], state={"cursor": 2})
    stateless = FakeSource("stateless", [{"source_url": "https://b"}], text=None)
    broken = FakeSource("broken", error=RuntimeError("site down"))
    _use_sources(monkeypatch, ok, stateless, broken, saved_states={"ok": {"cursor": 1}})

    result = asyncio.run(collection.run_scheduled_collection(RUN_AT))

    assert ok.received_state == {"cursor": 1}
    assert broken.received_state is None
    # 실패한 사이트와 상태가 없는 사이트는 갱신하지 않음
    assert result["source_states"] == {"ok": {"cursor": 2}}
    assert result["collected"] == 2
    assert result["collect_failures"] == [
        "broken: 사이트 수집 실패 (RuntimeError('site down'))"
    ]

    batch_doc = fake_env.saved[result["context_s3_key"]]
    assert batch_doc["contexts"] == {
        "ok-0": {
            "source_url": "https://a",
            "keys": ["summary"],
            "reference_date": "2026-11-29",  # 게시일을 모르면 수집일
            "source": "ok",
            "has_text_request": True,
        },
        "stateless-1": {
            "source_url": "https://b",
            "keys": ["summary"],
            "reference_date": "2026-11-29",  # 게시일을 모르면 수집일
            "source": "stateless",
            "has_text_request": False,
        },
    }
    assert [line["custom_id"] for line in fake_env.lines] == ["ok-0"]


DETAIL_URL = "https://www.contestkorea.com/sub/view.php?str_no="


@pytest.fixture
def contest_site(monkeypatch):
    """목록에 있는 게시물(posts)과 파싱에 실패하는 게시물(broken)을 바꿔 가며 쓰는 가짜 사이트"""
    site = SimpleNamespace(posts=[], broken=set(), parsed=[])

    async def detail_urls(list_url, last_str_no):
        if list_url != contest_korea.CONTEST_LIST:
            return []
        return [f"{DETAIL_URL}{no}" for no in site.posts if no > last_str_no]

    def parse(url):
        site.parsed.append(int(url.removeprefix(DETAIL_URL)))
        if site.parsed[-1] in site.broken:
            raise ValueError("bad html")
        return {}

    monkeypatch.setattr(contest_korea, "_contest_korea_detail_urls", detail_urls)
    monkeypatch.setattr(contest_korea, "parse_contest_korea", parse)
    return site


def _collect_contest(source, state):
    pages, new_state = asyncio.run(source.collect(RUN_AT, RUN_AT, state))
    # 실제처럼 S3 JSON을 거친 상태를 다음 수집에 넘김
    return [page["source_url"] for page in pages], json.loads(json.dumps(new_state))


def test_contest_korea_retries_failed_page_in_next_collection(contest_site):
    source = contest_korea.ContestKoreaSource()
    bad, good = 202611290007, 202611290008
    contest_site.posts, contest_site.broken = [bad, good], {bad}

    urls, state = _collect_contest(source, None)
    assert urls == [f"{DETAIL_URL}{good}"]
    assert state["contest"] == good
    assert state["failed_pages"] == {f"{DETAIL_URL}{bad}": 1}
    assert source.collect_failures == [
        f"상세 페이지 파싱 실패 1/3, 다음 수집에서 재시도: {DETAIL_URL}{bad} "
        "(ValueError('bad html'))"
    ]

    # 다음 수집에서 실패한 게시물만 다시 파싱하고, 성공하면 상태에서 제거
    contest_site.broken, contest_site.parsed = set(), []
    urls, state = _collect_contest(source, state)
    assert urls == [f"{DETAIL_URL}{bad}"] and contest_site.parsed == [bad]
    assert state["contest"] == good and "failed_pages" not in state
    assert source.collect_failures == []


def test_contest_korea_stops_retrying_after_max_attempts(contest_site):
    source = contest_korea.ContestKoreaSource()
    bad = 202611290007
    contest_site.posts, contest_site.broken = [bad], {bad}

    state = None
    for _ in range(contest_korea.MAX_DETAIL_ATTEMPTS):
        _, state = _collect_contest(source, state)
    assert "3/3, 재시도 중단" in source.collect_failures[0]
    assert "failed_pages" not in state

    contest_site.parsed = []
    assert _collect_contest(source, state)[0] == []
    assert contest_site.parsed == [] and source.collect_failures == []


@pytest.mark.parametrize("state", [None, "x", {}, {"failed_pages": ["x"]}])
def test_contest_korea_ignores_missing_or_malformed_failed_pages(state):
    assert contest_korea._failed_pages(state) == {}


def _uos_page(name: str, published: datetime) -> dict:
    return {"source_url": name, "published_date": f"{published:%Y-%m-%d %H:%M:%S}"}


@pytest.fixture
def uos_feeds(monkeypatch):
    """피드 이름별 내용 (게시물 목록 또는 발생시킬 예외)"""
    feeds = {"general": [], "haksa": []}
    names = {url: name for name, url in uos.UOS_RSS_FEEDS.items()}

    def parse(url):
        content = feeds[names[url]]
        if isinstance(content, Exception):
            raise content
        return content

    monkeypatch.setattr(uos, "parse_uos_rss", parse)
    return feeds


def _collect_uos(source, end, state):
    start = end - collection.COLLECT_INTERVAL
    pages, new_state = asyncio.run(source.collect(start, end, state))
    return [page["source_url"] for page in pages], json.loads(json.dumps(new_state))


def test_uos_recovers_window_of_failed_feed_in_next_collection(uos_feeds):
    source = uos.UosSource()
    first, second = RUN_AT, RUN_AT + collection.COLLECT_INTERVAL
    before, during, after = (
        first - timedelta(hours=13),
        first - timedelta(hours=1),
        first + timedelta(hours=1),
    )
    uos_feeds["general"] = ValueError("bad rss")
    uos_feeds["haksa"] = [_uos_page("h-during", during)]

    urls, state = _collect_uos(source, first, None)
    assert urls == ["h-during"]
    assert state == {
        "general": (first - collection.COLLECT_INTERVAL).isoformat(),
        "haksa": first.isoformat(),
        "collected": {"h-during": during.isoformat()},
    }
    assert source.collect_failures == [
        "RSS 파싱 실패, 다음 수집에서 2026-11-29 00:00 게시물부터 재시도: "
        f"{uos.UOS_RSS_GENERAL} (ValueError('bad rss'))"
    ]

    # 실패했던 피드만 누락된 구간부터 다시 수집하고, 성공한 피드는 이번 구간만 수집
    uos_feeds["general"] = [
        _uos_page("g-before", before),
        _uos_page("g-during", during),
        _uos_page("g-after", after),
    ]
    uos_feeds["haksa"].append(_uos_page("h-after", after))
    urls, state = _collect_uos(source, second, state)
    assert urls == ["g-during", "g-after", "h-after"]
    assert state == {"general": second.isoformat(), "haksa": second.isoformat()}
    assert source.collect_failures == []


def test_uos_keeps_oldest_window_while_feed_keeps_failing(uos_feeds):
    uos_feeds["general"] = ValueError("bad rss")
    state = None
    for i in range(3):
        _, state = _collect_uos(
            uos.UosSource(), RUN_AT + i * collection.COLLECT_INTERVAL, state
        )
    assert state["general"] == (RUN_AT - collection.COLLECT_INTERVAL).isoformat()


def test_uos_does_not_recollect_page_already_collected_from_other_feed(uos_feeds):
    """두 피드에 같은 URL이 있을 때, 실패했던 피드를 다시 수집해도 중복으로 수집하지 않음"""
    source = uos.UosSource()
    published = RUN_AT - timedelta(hours=1)
    shared = _uos_page("shared", published)
    uos_feeds["general"] = ValueError("bad rss")
    uos_feeds["haksa"] = [shared]
    urls, state = _collect_uos(source, RUN_AT, None)
    assert urls == ["shared"]

    # general이 한 번 더 실패해도 이미 수집한 게시물을 계속 기억
    uos_feeds["haksa"] = []
    second = RUN_AT + collection.COLLECT_INTERVAL
    urls, state = _collect_uos(source, second, state)
    assert urls == [] and state["collected"] == {"shared": published.isoformat()}

    # general이 복구되면 빠졌던 게시물만 수집하고, 더 필요 없는 기록은 삭제
    uos_feeds["general"] = [shared, _uos_page("missed", published)]
    third = second + collection.COLLECT_INTERVAL
    urls, state = _collect_uos(source, third, state)
    assert urls == ["missed"]
    assert state == {"general": third.isoformat(), "haksa": third.isoformat()}


def test_uos_same_url_in_both_feeds_is_collected_once(uos_feeds):
    page = _uos_page("shared", RUN_AT - timedelta(hours=1))
    uos_feeds["general"] = uos_feeds["haksa"] = [page]
    urls, state = _collect_uos(uos.UosSource(), RUN_AT, None)
    assert urls == ["shared"] and "collected" not in state


@pytest.mark.parametrize(
    "state",
    [
        None,
        "x",
        {},
        {"collected": ["old"]},
        {"general": 3},
        {"general": "x"},
        {"general": "2026-11-01"},
    ],
)
def test_uos_uses_current_window_without_valid_state(uos_feeds, state):
    """상태가 없거나 형식이 잘못됐거나 시간대가 없으면 이번 구간만 수집"""
    uos_feeds["general"] = [
        _uos_page("old", RUN_AT - timedelta(hours=13)),
        _uos_page("new", RUN_AT - timedelta(hours=12)),
    ]
    assert _collect_uos(uos.UosSource(), RUN_AT, state)[0] == ["new"]


def test_uos_rerun_of_past_window_ignores_newer_state(uos_feeds):
    """과거 구간을 수동으로 다시 실행하면 저장된 시각이 더 늦어도 그 구간을 수집"""
    uos_feeds["general"] = [_uos_page("a", RUN_AT - timedelta(hours=1))]
    state = {"general": (RUN_AT + timedelta(days=1)).isoformat()}
    assert _collect_uos(uos.UosSource(), RUN_AT, state)[0] == ["a"]


def test_run_scheduled_collection_reports_page_failures(monkeypatch, fake_env):
    class BrokenRequest(FakeSource):
        def build_request(self, index, page):
            raise ValueError("bad page")

    source = BrokenRequest("site", [{"source_url": "https://a"}])
    source.collect_failures = ["RSS 파싱 실패"]
    _use_sources(monkeypatch, source)

    result = asyncio.run(collection.run_scheduled_collection(RUN_AT))

    assert result["collected"] == 1 and result["batch_id"] is None
    assert result["collect_failures"] == [
        "site: RSS 파싱 실패",
        "site: 배치 요청 생성 실패: https://a (ValueError('bad page'))",
    ]


@pytest.mark.parametrize(
    "pages, broken_request, saved",
    [
        ([], False, [{"site": {"cursor": 2}}]),
        # 배치 결과를 처리한 뒤에 저장
        ([{"source_url": "https://a"}], False, []),
        # 요청 생성에 모두 실패하면 상태를 진행하지 않아 다음 수집에서 재시도
        ([{"source_url": "https://a"}], True, []),
    ],
)
def test_run_scheduled_collection_saves_state_only_without_pages(
    monkeypatch, fake_env, pages, broken_request, saved
):
    source = FakeSource("site", pages, state={"cursor": 2})
    if broken_request:
        monkeypatch.setattr(source, "build_request", lambda index, page: 1 / 0)
    _use_sources(monkeypatch, source)
    calls = []
    monkeypatch.setattr(collection, "save_collector_state", calls.append)

    asyncio.run(collection.run_scheduled_collection(RUN_AT))

    assert calls == saved


def test_run_scheduled_collection_without_pages(monkeypatch, fake_env):
    _use_sources(monkeypatch, FakeSource("site"))

    result = asyncio.run(collection.run_scheduled_collection(RUN_AT))

    assert result["collected"] == 0 and result["collect_failures"] == []
    assert result["batch_id"] is None and fake_env.batches == []


# ---------- 연도 없는 날짜의 기준일(게시일) ----------


@pytest.mark.parametrize(
    "published_date, expected",
    [
        ("Sun, 20 Dec 2026 10:00:00 +0900", "2026-12-20"),
        # UTC로 전날이어도 KST 날짜 기준
        ("Sat, 19 Dec 2026 16:00:00 GMT", "2026-12-20"),
        ("2026-12-20T09:00:00", "2026-12-20"),  # 시간대 없으면 KST
        ("", None),
        ("not a date", None),
    ],
)
def test_uos_posted_date(published_date, expected):
    posted = get_source("uos").posted_date({"published_date": published_date})
    assert (posted.isoformat() if posted else None) == expected


@pytest.mark.parametrize(
    "str_no, expected",
    [
        ("202612200012", "2026-12-20"),
        ("202612230001", "2026-12-23"),  # 오늘 게시
        ("202612240001", None),  # 미래 날짜
        ("202613400012", None),  # 없는 날짜
        ("20261220", None),  # 일련번호 없음
        ("12345", None),  # 형식이 다름
        (None, None),  # str_no 없음
    ],
)
def test_contest_korea_posted_date(str_no, expected, monkeypatch):
    monkeypatch.setattr(contest_korea, "_today", lambda: date(2026, 12, 23))
    url = "https://www.contestkorea.com/sub/view.php"
    if str_no:
        url += f"?str_no={str_no}"

    posted = get_source("contest_korea").posted_date({"source_url": url})

    assert (posted.isoformat() if posted else None) == expected


def test_run_scheduled_collection_sends_reference_date(monkeypatch, fake_env):
    class PostedSource(FakeSource):
        def posted_date(self, page):
            return datetime(2026, 11, 20).date()

    posted = PostedSource("posted", [{"source_url": "https://a"}])
    _use_sources(monkeypatch, posted)

    result = asyncio.run(collection.run_scheduled_collection(RUN_AT))

    batch_doc = fake_env.saved[result["context_s3_key"]]
    assert batch_doc["contexts"]["posted-0"]["reference_date"] == "2026-11-20"
    (line,) = fake_env.lines
    developer, user = line["body"]["messages"]
    # 기준일은 user 메시지 첫 줄에 넣고 developer 프롬프트는 요청마다 같게 유지
    assert user["content"][0] == {"type": "text", "text": "기준일(게시일): 2026-11-20"}
    assert user["content"][1] == {"type": "text", "text": "본문"}
    assert "2026" not in developer["content"][0]["text"]


def test_prompts_have_no_fixed_year():
    for prompt_set in (CONTEST_PROMPTS, UOS_PROMPTS):
        for request_type in ("text", "image"):
            prompt, _ = prompt_set.get(request_type)
            assert "올해" not in prompt
    for key in ("application_start_at", "application_end_at"):
        assert (
            request_lines.REFERENCE_DATE_LABEL.split("(")[0] in FIELD_DESCRIPTIONS[key]
        )

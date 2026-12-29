import asyncio
from datetime import date, datetime
import io
import json
from types import SimpleNamespace

import pytest

from config.settings import settings
from llm.prompts import (
    CONTEST_IMAGE_PROMPT,
    CONTEST_PROMPTS,
    FIELDS_DESCRIPTION,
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
    page = {key: None for key in FIELDS_DESCRIPTION}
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


def test_contest_korea_records_failed_detail_pages(monkeypatch):
    url = "https://www.contestkorea.com/sub/view.php?str_no=202611290007"

    async def detail_urls(list_url, last_str_no):
        return [url]

    def broken(url):
        raise ValueError("bad html")

    monkeypatch.setattr(contest_korea, "_contest_korea_detail_urls", detail_urls)
    monkeypatch.setattr(contest_korea, "parse_contest_korea", broken)
    source = contest_korea.ContestKoreaSource()

    pages, _ = asyncio.run(source.collect(RUN_AT, RUN_AT, None))
    assert pages == []
    assert source.collect_failures == [
        f"상세 페이지 파싱 실패: {url} (ValueError('bad html'))"
    ]

    # 같은 실행 환경의 다음 수집에 이전 실패가 남지 않음
    monkeypatch.setattr(contest_korea, "parse_contest_korea", lambda url: {})
    pages, _ = asyncio.run(source.collect(RUN_AT, RUN_AT, None))
    assert len(pages) == 1 and source.collect_failures == []


def test_uos_records_failed_feeds(monkeypatch):
    bad_feed = uos.UOS_RSS_FEEDS[0]

    def parse(url):
        if url == bad_feed:
            raise ValueError("bad rss")
        return []

    monkeypatch.setattr(uos, "parse_uos_rss", parse)
    source = uos.UosSource()

    assert asyncio.run(source.collect(RUN_AT, RUN_AT, None)) == ([], None)
    assert source.collect_failures == [
        f"RSS 파싱 실패: {bad_feed} (ValueError('bad rss'))"
    ]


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
        assert request_lines.REFERENCE_DATE_LABEL.split("(")[0] in FIELDS_DESCRIPTION[key]

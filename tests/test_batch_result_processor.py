import asyncio
from dataclasses import dataclass
from datetime import date, datetime
import io
import json
from types import SimpleNamespace

from botocore.exceptions import ClientError
import pytest
import requests

from common.types import ActivityKind, Category, TargetParticipants
from config.settings import settings
from llm import batch_webhooks
from llm.prompts import CONTEST_IMAGE_PROMPT, FIELD_DESCRIPTIONS, UOS_IMAGE_PROMPT
from services import backend_client, backend_delivery, notification
from services.backend_client import BackendResponseError
from services.batch import jobs as batch_jobs
from services.batch import output as batch_output
from services.pipeline import (
    base64_retry,
    collection,
    dispatcher,
    finalize,
    image_stage,
    text_stage,
)
from sources.base import Source
from storage import batch_context, pending_results
from storage.batch_context import _json_default

TEXT_KEY = "batch_contexts/20261129T1200.json"
IMAGE_KEY = "batch_contexts/20261129T1200_image.json"
UOS_KEYS = [key for key in FIELD_DESCRIPTIONS if key != "title"]
FULL = {
    "host_organization": "서울시립대",
    "target_participants": "대학생만 가능",
    "is_for_enrolled_only": True,
    "application_start_at": "2026-12-01",
    "application_end_at": "2099-01-10",
    "prize_info": "1등: 100만원",
    "total_prize_amount": 1000000,
    "activity_kind": "공모전",
    "category": ["IT/개발"],
    "is_team": True,
    "summary": "요약",
}


def ok_line(custom_id: str, content: dict, finish_reason: str = "stop") -> dict:
    return {
        "id": f"req-{custom_id}",
        "custom_id": custom_id,
        "error": None,
        "response": {
            "status_code": 200,
            "body": {
                "choices": [
                    {
                        "finish_reason": finish_reason,
                        "message": {
                            "content": json.dumps(content, ensure_ascii=False),
                            "refusal": None,
                        },
                    }
                ]
            },
        },
    }


def empty(keys: list[str], **values) -> dict:
    return {**{key: None for key in keys}, **values}


def uos_context(title: str, images: list[str] | None = None) -> dict:
    return {
        "source": "uos",
        "source_url": f"https://www.uos.ac.kr/{title}",
        "title": title,
        "images": images or [],
        "urls": [{"type": "SOURCE_ORIGINAL", "url": f"https://www.uos.ac.kr/{title}"}],
        "keys": UOS_KEYS,
        "has_text_request": True,
    }


def jsonl(lines: list[dict]) -> str:
    return "\n".join(json.dumps(line, ensure_ascii=False) for line in lines)


# 새로 만든 배치의 생성 시각 (테스트 문서의 수집 구간보다 이후)
CREATED_AT_BASE = 2_000_000_000


class FakeEnv:
    """S3, OpenAI, 백엔드 호출을 메모리로 대체"""

    def __init__(self, monkeypatch):
        self.store: dict[str, dict] = {}
        self.posted: list[list[dict]] = []
        self.state_saves: list[dict] = []
        self.usage_logs: list[dict] = []
        self.webhooks_ensured: list[str] = []
        self.created_batches: list[dict] = []
        self.uploaded: list[str] = []
        self.files: dict[str, str] = {}
        self.batches: dict[str, SimpleNamespace] = {}
        self.posted_urls: list[str] = []
        self.post_error: Exception | None = None
        self.url_errors: dict[str, Exception] = {}  # 특정 백엔드 주소만 실패

        env = self

        class Files:
            async def create(self, file, purpose):
                env.uploaded.append(file[1].decode("utf-8"))
                return SimpleNamespace(id=f"file-{len(env.uploaded)}")

            async def content(self, file_id):
                return SimpleNamespace(text=env.files[file_id])

        class Batches:
            async def create(self, **kwargs):
                env.created_batches.append(kwargs)
                batch_id = f"batch-image-{len(env.created_batches)}"
                return SimpleNamespace(
                    id=batch_id,
                    metadata=kwargs["metadata"],
                    created_at=CREATED_AT_BASE + len(env.created_batches),
                )

            def list(self, limit=None):
                async def newest_first():
                    for i in range(len(env.created_batches), 0, -1):
                        yield SimpleNamespace(
                            id=f"batch-image-{i}",
                            metadata=env.created_batches[i - 1]["metadata"],
                            created_at=CREATED_AT_BASE + i,
                        )

                return newest_first()

            async def retrieve(self, batch_id):
                return env.batches[batch_id]

        async def ensure(request_type):
            env.webhooks_ensured.append(request_type)

        def post(competitions, x_ai_api_key, url):
            env.posted_urls.append(url)
            error = env.url_errors.get(url) or env.post_error
            if error:
                raise error
            env.posted.append(competitions)
            return _response(201, '{"message": "등록됨"}'.encode())

        fake_client = SimpleNamespace(files=Files(), batches=Batches())
        # 배치 조회(dispatcher)와 배치 제출(batch_jobs) 양쪽에서 사용
        for module in (dispatcher, batch_jobs):
            monkeypatch.setattr(module, "client", fake_client)
        # 컨텍스트 문서를 읽고 쓰는 모든 모듈
        for module in (
            batch_jobs,
            collection,
            finalize,
            text_stage,
            image_stage,
            dispatcher,
        ):
            monkeypatch.setattr(module, "save_batch_context", self.save)
        for module in (text_stage, image_stage, dispatcher):
            monkeypatch.setattr(module, "load_batch_context", self.load)
        monkeypatch.setattr(
            batch_jobs,
            "load_batch_context_if_exists",
            lambda key: self.load(key) if key in self.store else None,
        )
        # 처리 잠금 (잠금 동작 자체는 test_processing_lock.py에서 검증)
        self.locks: set[str] = set()
        self.lock_history: list[str] = []

        def acquire(key, expires_at):
            assert expires_at.utcoffset() is not None
            if key in self.locks:
                return False
            self.locks.add(key)
            self.lock_history.append(key)
            return True

        monkeypatch.setattr(dispatcher, "acquire_processing_lock", acquire)
        monkeypatch.setattr(dispatcher, "release_processing_lock", self.locks.discard)
        monkeypatch.setattr(backend_delivery, "post_competitions", post)
        monkeypatch.setattr(text_stage, "save_collector_state", self.state_saves.append)
        monkeypatch.setattr(batch_jobs, "ensure_batch_webhook", ensure)
        monkeypatch.setattr(
            batch_output,
            "write_gpt_usage_log",
            lambda usage, **kwargs: self.usage_logs.append({"usage": usage, **kwargs}),
        )

    def save(self, key, batch_doc):
        # 실제 S3 저장과 같은 JSON 직렬화를 거쳐 Enum·날짜가 문자열이 되도록 함
        self.store[key] = json.loads(json.dumps(batch_doc, default=_json_default))

    def load(self, key):
        return json.loads(json.dumps(self.store[key]))

    def add_batch(self, batch_id, metadata, output, status="completed"):
        self.files[f"out-{batch_id}"] = output
        self.batches[batch_id] = SimpleNamespace(
            id=batch_id,
            status=status,
            metadata=metadata,
            output_file_id=f"out-{batch_id}",
            error_file_id=None,
            created_at=1764370800,
        )


@pytest.fixture
def env(monkeypatch):
    return FakeEnv(monkeypatch)


# ---------- 배치 응답 한 줄 파싱 ----------


@pytest.mark.parametrize(
    "line, message",
    [
        ({"custom_id": "a", "error": {"code": "x"}}, "배치 요청 실패"),
        (
            {
                "custom_id": "a",
                "error": None,
                "response": {"status_code": 500, "body": {}},
            },
            "상태 코드",
        ),
        (ok_line("a", {"summary": "s"}, finish_reason="length"), "응답 미완료"),
        (ok_line("a", {"wrong": 1}), "형식 오류"),
        ({"custom_id": "a", "response": {"status_code": 200}}, "choices 없음"),
        (
            {
                "custom_id": "a",
                "response": {"status_code": 200, "body": {"choices": []}},
            },
            "choices 없음",
        ),
        (
            {
                "custom_id": "a",
                "response": {"status_code": 200, "body": {"choices": [{}]}},
            },
            "message 없음",
        ),
        (
            {
                "custom_id": "a",
                "response": {
                    "status_code": 200,
                    "body": {
                        "choices": [
                            {"finish_reason": "stop", "message": {"content": None}}
                        ]
                    },
                },
            },
            "content 없음",
        ),
    ],
)
def test_parse_response_line_errors(line, message):
    with pytest.raises(batch_output.BatchResponseError, match=message):
        batch_output.parse_response_line(line, ["summary"])


def test_parse_response_line_refusal():
    line = ok_line("a", {"summary": "s"})
    line["response"]["body"]["choices"][0]["message"]["refusal"] = "거부"
    with pytest.raises(batch_output.BatchResponseError, match="거부"):
        batch_output.parse_response_line(line, ["summary"])


def test_parse_response_line_converts_types():
    fields = batch_output.parse_response_line(ok_line("a", FULL), UOS_KEYS)
    assert fields["target_participants"] is TargetParticipants.UNIV_ONLY
    assert fields["activity_kind"] is ActivityKind.CONTEST
    assert fields["category"] == [Category.IT_DEVELOP]
    assert fields["application_end_at"] == date(2099, 1, 10)


# ---------- 텍스트 배치 결과 병합 ----------


def test_merge_text_batch_results_routes_each_page():
    page_contexts = {
        "uos-0": uos_context("바로전송", images=["a.png"]),
        "uos-1": uos_context("이미지대기", images=["b.png"]),
        "uos-2": uos_context("이미지없음"),
        "uos-3": uos_context("마감지남", images=["c.png"]),
        "uos-4": uos_context("응답없음", images=["d.png"]),
        "contest_korea-1": {
            "source": "contest_korea",
            "source_url": "https://www.contestkorea.com/1",
            "prefilled": {**FULL, "title": "전부 파서 추출"},
            "images": ["", "detail.png"],
            "urls": [],
            "keys": [],
            "has_text_request": False,
        },
    }
    output = jsonl(
        [
            ok_line("uos-0", FULL),
            ok_line("uos-1", {**FULL, "prize_info": None, "total_prize_amount": None}),
            ok_line("uos-2", {**FULL, "is_team": None, "category": []}),
            ok_line("uos-3", {**FULL, "application_end_at": "2020-01-01"}),
            ok_line("unknown-9", FULL),
        ]
    )

    competitions, image_contexts, image_lines = text_stage.merge_text_batch_results(
        page_contexts, output
    )

    by_title = {c["title"]: c for c in competitions}
    assert set(by_title) == {"바로전송", "이미지없음", "전부 파서 추출"}
    # 응답 키가 context에 추가됨
    assert page_contexts["uos-0"]["host_organization"] == "서울시립대"
    # 이미지가 없으면 빈 필드가 있어도 바로 전송, 카테고리는 기타로 지정
    assert by_title["이미지없음"]["is_team"] is None
    assert by_title["이미지없음"]["category"] == [Category.ETC]
    # S3에 문자열로 저장된 prefilled가 Enum·날짜로 변환됨
    assert by_title["전부 파서 추출"]["activity_kind"] is ActivityKind.CONTEST
    assert by_title["전부 파서 추출"]["application_end_at"] == date(2099, 1, 10)
    # 빈 대표 이미지 링크는 제외
    assert by_title["전부 파서 추출"]["images"] == ["detail.png"]

    assert list(image_contexts) == ["uos-1"]
    assert image_contexts["uos-1"]["keys"] == ["prize_info", "total_prize_amount"]
    assert len(image_lines) == 1


# ---------- 날짜 사후 검증 (경고 로그만, 값은 보정하지 않음) ----------


@pytest.mark.parametrize(
    "start, end, reference_date, expected",
    [
        (date(2026, 12, 1), date(2027, 1, 15), "2026-12-20", []),
        # 연도 없는 마감일을 올해로 잘못 잡은 경우
        (None, date(2026, 1, 15), "2026-12-20", ["기준일"]),
        # 시작일을 마감일 이후 연도로 잘못 잡은 경우
        (date(2027, 12, 28), date(2027, 1, 15), "2026-12-20", ["시작일"]),
        (date(2026, 12, 28), date(2026, 1, 15), "2026-12-20", ["기준일", "시작일"]),
        # 마감일이 기준일 당일이면 정상
        (None, date(2026, 12, 20), "2026-12-20", []),
        # 기준일이 없으면 시작일·마감일 순서만 검사
        (None, date(2026, 1, 15), None, []),
        (date(2026, 12, 1), date(9999, 12, 31), "2026-12-20", []),
    ],
)
def test_warn_suspicious_dates(caplog, start, end, reference_date, expected):
    fields = {"application_start_at": start, "application_end_at": end}
    with caplog.at_level("WARNING", logger=finalize.__name__):
        finalize.warn_suspicious_dates(fields, reference_date, "https://x/1")

    messages = [record.getMessage() for record in caplog.records]
    assert len(messages) == len(expected)
    for message, keyword in zip(messages, expected):
        assert message.startswith(("마감일", "시작일"))
        assert keyword in message
        assert "https://x/1" in message


def test_text_stage_warns_suspicious_dates(caplog):
    page_contexts = {
        "uos-0": {**uos_context("마감연도오류"), "reference_date": "2026-12-20"},
        "uos-1": {**uos_context("시작연도오류"), "reference_date": "2026-12-20"},
    }
    output = jsonl(
        [
            ok_line(
                "uos-0",
                {
                    **FULL,
                    "application_start_at": None,
                    "application_end_at": "2026-01-15",
                },
            ),
            ok_line(
                "uos-1",
                {
                    **FULL,
                    "application_start_at": "2099-12-28",
                    "application_end_at": "2099-01-15",
                },
            ),
        ]
    )

    with caplog.at_level("WARNING", logger=finalize.__name__):
        competitions, _, _ = text_stage.merge_text_batch_results(page_contexts, output)

    # 값은 그대로 두고 경고만 남김 (마감일 오류는 기존대로 마감 지난 활동으로 필터링)
    assert [c["title"] for c in competitions] == ["시작연도오류"]
    assert competitions[0]["application_start_at"] == date(2099, 12, 28)
    warnings = [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]
    assert len(warnings) == 2
    assert "마감연도오류" in warnings[0] and "기준일" in warnings[0]
    assert "시작연도오류" in warnings[1] and "시작일" in warnings[1]


@pytest.mark.parametrize(
    "keys, warned",
    [
        # 이미지에서 날짜를 새로 채운 경우만 검사
        (["application_start_at"], True),
        # 텍스트 단계에서 이미 검사한 날짜는 다시 경고하지 않음
        (["prize_info"], False),
    ],
)
def test_image_stage_warns_only_for_image_filled_dates(caplog, keys, warned):
    page_contexts = {
        "uos-1": {
            "source": "uos",
            "source_url": "https://www.uos.ac.kr/1",
            "reference_date": "2026-12-20",
            "fields": {
                **FULL,
                "title": "제목",
                "application_start_at": "2099-12-28",
                "application_end_at": "2099-01-15",
                "images": ["a.png"],
                "urls": [],
            },
            "keys": keys,
        }
    }
    output = jsonl([ok_line("uos-1", empty(keys))])

    with caplog.at_level("WARNING", logger=finalize.__name__):
        competitions = image_stage.merge_image_batch_results(page_contexts, output)

    assert len(competitions) == 1
    warnings = [r for r in caplog.records if "시작일" in r.getMessage()]
    assert bool(warnings) is warned


def test_image_request_line_uses_image_prompt_and_missing_keys():
    page_contexts = {
        "uos-1": uos_context("시립대", images=["b.png"]),
        "contest_korea-1": {
            "source": "contest_korea",
            "source_url": "https://www.contestkorea.com/1",
            "prefilled": {"title": "콘코"},
            "images": ["", "main.png", "detail.png"],
            "urls": [],
            "keys": ["summary"],
            "has_text_request": True,
        },
    }
    output = jsonl(
        [
            ok_line("uos-1", {**FULL, "summary": None}),
            ok_line("contest_korea-1", {"summary": "요약"}),
        ]
    )
    _, image_contexts, image_lines = text_stage.merge_text_batch_results(
        page_contexts, output
    )
    lines = {line["custom_id"]: line for line in image_lines}

    uos_body = lines["uos-1"]["body"]
    assert uos_body["messages"][0]["content"][0]["text"].startswith(UOS_IMAGE_PROMPT)
    assert uos_body["messages"][1]["content"] == [
        {"type": "image_url", "image_url": {"url": "b.png"}}
    ]
    assert list(uos_body["response_format"]["json_schema"]["schema"]["properties"]) == [
        "summary"
    ]

    ck_body = lines["contest_korea-1"]["body"]
    assert ck_body["messages"][0]["content"][0]["text"].startswith(CONTEST_IMAGE_PROMPT)
    # 빈 이미지 링크는 제외
    assert [c["image_url"]["url"] for c in ck_body["messages"][1]["content"]] == [
        "main.png",
        "detail.png",
    ]
    assert "title" not in image_contexts["contest_korea-1"]["keys"]


def test_image_request_line_keeps_reference_date():
    """텍스트 단계의 기준일을 이미지 컨텍스트와 이미지 요청에도 그대로 전달"""
    page_contexts = {
        "uos-1": {
            **uos_context("시립대", images=["b.png"]),
            "reference_date": "2026-12-20",
        }
    }
    output = jsonl([ok_line("uos-1", {**FULL, "summary": None})])

    _, image_contexts, image_lines = text_stage.merge_text_batch_results(
        page_contexts, output
    )

    assert image_contexts["uos-1"]["reference_date"] == "2026-12-20"
    user_content = image_lines[0]["body"]["messages"][1]["content"]
    assert user_content == [
        {"type": "text", "text": "기준일(게시일): 2026-12-20"},
        {"type": "image_url", "image_url": {"url": "b.png"}},
    ]


# ---------- 텍스트 배치 처리 전체 흐름 ----------


def _text_batch_doc(page_contexts: dict) -> dict:
    return {
        "window_start": "2026-11-29T00:00:00+09:00",
        "window_end": "2026-11-29T12:00:00+09:00",
        "source_states": {
            "contest_korea": {"contest": 202611290001, "activity": 202611290002}
        },
        "batch_id": "batch-text",
        "input_file_id": "file-text",
        "contexts": page_contexts,
    }


def test_process_text_batch_results_submits_image_batch_and_posts(env):
    env.store[TEXT_KEY] = _text_batch_doc(
        {
            "uos-0": uos_context("바로전송"),
            "uos-1": uos_context("이미지대기", ["b.png"]),
        }
    )
    output = jsonl(
        [ok_line("uos-0", FULL), ok_line("uos-1", {**FULL, "is_team": None})]
    )

    result = asyncio.run(text_stage.process_text_batch_results(output, TEXT_KEY))

    assert result["sent"] == 1 and result["image_requests"] == 1
    assert result["image_context_s3_key"] == IMAGE_KEY
    assert [[c["title"] for c in batch] for batch in env.posted] == [["바로전송"]]
    assert env.state_saves == [env.store[TEXT_KEY]["source_states"]]
    assert env.webhooks_ensured == ["image"]

    metadata = env.created_batches[0]["metadata"]
    assert metadata["request_type"] == "image"
    assert metadata["context_s3_key"] == IMAGE_KEY

    image_batch_doc = env.store[IMAGE_KEY]
    assert image_batch_doc["batch_id"] == result["image_batch_id"]
    assert image_batch_doc["text_context_key"] == TEXT_KEY
    assert image_batch_doc["contexts"]["uos-1"]["keys"] == ["is_team"]
    assert env.store[TEXT_KEY]["processed_at"]


def test_process_text_batch_results_is_idempotent(env):
    env.store[TEXT_KEY] = _text_batch_doc({"uos-0": uos_context("바로전송")})
    output = jsonl([ok_line("uos-0", FULL)])

    asyncio.run(text_stage.process_text_batch_results(output, TEXT_KEY))
    result = asyncio.run(text_stage.process_text_batch_results(output, TEXT_KEY))

    assert result["skipped"] == "already_processed"
    assert len(env.posted) == 1


def test_retry_after_post_failure_does_not_resubmit_image_batch(env):
    env.store[TEXT_KEY] = _text_batch_doc(
        {
            "uos-0": uos_context("바로전송"),
            "uos-1": uos_context("이미지대기", ["b.png"]),
        }
    )
    output = jsonl(
        [ok_line("uos-0", FULL), ok_line("uos-1", {**FULL, "is_team": None})]
    )

    env.post_error = RuntimeError("backend down")
    with pytest.raises(RuntimeError):
        asyncio.run(text_stage.process_text_batch_results(output, TEXT_KEY))
    assert env.state_saves == []
    assert "processed_at" not in env.store[TEXT_KEY]

    env.post_error = None
    result = asyncio.run(text_stage.process_text_batch_results(output, TEXT_KEY))

    assert len(env.created_batches) == 1
    assert result["image_batch_id"] == "batch-image-1"
    assert len(env.posted) == 1


# ---------- 이미지 배치 처리 ----------


def _prepare_image_batch_doc(env) -> None:
    env.store[TEXT_KEY] = _text_batch_doc(
        {
            "uos-1": uos_context("이미지로채움", ["b.png"]),
            "uos-2": uos_context("이미지실패", ["c.png"]),
            "uos-3": uos_context("이미지로마감확인", ["d.png"]),
        }
    )
    text_output = jsonl(
        [
            ok_line("uos-1", empty(UOS_KEYS, summary="요약1", is_team=True)),
            ok_line("uos-2", empty(UOS_KEYS, summary="요약2")),
            ok_line("uos-3", empty(UOS_KEYS, summary="요약3")),
        ]
    )
    asyncio.run(text_stage.process_text_batch_results(text_output, TEXT_KEY))


def test_process_image_batch_results(env):
    _prepare_image_batch_doc(env)
    keys_of = lambda cid: env.store[IMAGE_KEY]["contexts"][cid]["keys"]
    output = jsonl(
        [
            ok_line(
                "uos-1",
                empty(
                    keys_of("uos-1"),
                    activity_kind="해커톤",
                    application_end_at="2099-03-01",
                    category=["디자인"],
                ),
            ),
            # uos-2 응답 없음 → 텍스트 추출값만으로 전송
            ok_line("uos-3", empty(keys_of("uos-3"), application_end_at="2020-01-01")),
        ]
    )

    result = asyncio.run(image_stage.process_image_batch_results(output, IMAGE_KEY))

    assert result == {
        "total": 3,
        "sent": 2,
        "rejected": 0,
        "failed": 0,
        "filtered": 1,
        "failures": [],
        "backend_error": None,
        "backend_response": {"status_code": 201, "body": {"message": "등록됨"}},
        "base64_retry_requests": 0,
        "base64_batch_id": None,
        "base64_context_s3_key": None,
        "text_context_key": TEXT_KEY,
        "context_s3_key": IMAGE_KEY,
    }
    by_title = {c["title"]: c for c in env.posted[-1]}
    assert set(by_title) == {"이미지로채움", "이미지실패"}

    filled = by_title["이미지로채움"]
    assert filled["activity_kind"] is ActivityKind.HACKATHON
    assert filled["application_end_at"] == date(2099, 3, 1)
    assert filled["category"] == [Category.DESIGN]
    # 이미지 응답의 null이 텍스트 단계 값을 덮어쓰지 않음
    assert filled["is_team"] is True
    assert filled["summary"] == "요약1"
    assert filled["urls"][0]["type"] == "SOURCE_ORIGINAL"

    fallback = by_title["이미지실패"]
    assert fallback["application_end_at"] is None
    assert fallback["category"] == [Category.ETC]

    again = asyncio.run(image_stage.process_image_batch_results(output, IMAGE_KEY))
    assert again["skipped"] == "already_processed"


# ---------- 웹훅 라우트별 진입점 ----------


def test_process_completed_batch_routing(env, monkeypatch):
    calls = []

    async def fake_text(lines, key, batch_created_at):
        calls.append(("text", key, len(lines)))
        return {"ok": "text"}

    async def fake_image(lines, key, batch_created_at):
        calls.append(("image", key, len(lines)))
        return {"ok": "image"}

    monkeypatch.setitem(dispatcher._PROCESSORS, "text", fake_text)
    monkeypatch.setitem(dispatcher._PROCESSORS, "image", fake_image)

    output = jsonl([ok_line("uos-0", FULL)])
    env.add_batch(
        "b-text", {"request_type": "text", "context_s3_key": TEXT_KEY}, output
    )
    env.add_batch("b-old", {"context_s3_key": TEXT_KEY}, output)
    env.add_batch(
        "b-image", {"request_type": "image", "context_s3_key": IMAGE_KEY}, output
    )
    env.add_batch("b-nokey", {"request_type": "text"}, output)

    run = lambda batch_id, kind: asyncio.run(
        dispatcher.process_completed_batch(batch_id, kind)
    )
    assert run("b-text", "image") is None
    assert run("b-image", "text") is None
    assert run("b-text", "text") == {"ok": "text"}
    assert run("b-old", "text") == {"ok": "text"}  # request_type 없는 이전 배치
    assert run("b-image", "image") == {"ok": "image"}
    with pytest.raises(RuntimeError, match="context_s3_key"):
        run("b-nokey", "text")

    assert calls == [
        ("text", TEXT_KEY, 1),
        ("text", TEXT_KEY, 1),
        ("image", IMAGE_KEY, 1),
    ]
    # 다른 종류의 배치는 잠금을 잡지 않음 (해당 종류 라우트의 처리를 막지 않도록)
    assert env.lock_history == [TEXT_KEY, TEXT_KEY, IMAGE_KEY]
    assert env.locks == set()


def test_concurrent_duplicate_webhooks_process_once(env, monkeypatch):
    """같은 배치 웹훅이 동시에 두 번 처리되면 하나만 처리하고 나머지는 Lambda 재시도로 넘김"""
    calls = []
    started = asyncio.Event()
    release = asyncio.Event()

    async def slow_text(lines, key, batch_created_at):
        calls.append(key)
        started.set()
        await release.wait()
        return {"ok": "text"}

    monkeypatch.setitem(dispatcher._PROCESSORS, "text", slow_text)
    env.add_batch("b-text", {"request_type": "text", "context_s3_key": TEXT_KEY}, "")

    async def run_both():
        first = asyncio.create_task(
            dispatcher.process_completed_batch("b-text", "text")
        )
        await started.wait()
        # 첫 실행이 처리 중일 때 들어온 중복 웹훅
        with pytest.raises(dispatcher.BatchLockedError):
            await dispatcher.process_completed_batch("b-text", "text")
        assert env.locks == {TEXT_KEY}  # 잡지 못한 실행이 남의 잠금을 풀지 않음
        release.set()
        return await first

    assert asyncio.run(run_both()) == {"ok": "text"}
    assert calls == [TEXT_KEY]
    assert env.locks == set()  # 처리가 끝나면 잠금 해제


def test_processing_lock_released_after_failure(env, monkeypatch):
    """처리 중 예외가 나도 잠금을 풀어 Lambda 재시도가 다시 처리할 수 있음"""

    async def boom(lines, key, batch_created_at):
        raise RuntimeError("s3 down")

    monkeypatch.setitem(dispatcher._PROCESSORS, "text", boom)
    env.add_batch("b-text", {"request_type": "text", "context_s3_key": TEXT_KEY}, "")

    with pytest.raises(RuntimeError, match="s3 down"):
        asyncio.run(dispatcher.process_completed_batch("b-text", "text"))
    assert env.locks == set()


def test_processing_lock_release_failure_keeps_result(env, monkeypatch):
    """잠금 해제가 실패해도 처리 결과는 그대로 반환 (잠금은 만료 후 넘겨받음)"""

    async def fake_text(lines, key, batch_created_at):
        return {"ok": "text"}

    def failing_release(key):
        raise RuntimeError("s3 down")

    monkeypatch.setitem(dispatcher._PROCESSORS, "text", fake_text)
    monkeypatch.setattr(dispatcher, "release_processing_lock", failing_release)
    env.add_batch("b-text", {"request_type": "text", "context_s3_key": TEXT_KEY}, "")

    assert asyncio.run(dispatcher.process_completed_batch("b-text", "text")) == {
        "ok": "text"
    }


# ---------- 부분 실패·재처리 ----------


def test_iter_output_lines_skips_corrupt_lines():
    output = "\n".join(
        [
            json.dumps({"custom_id": "a"}),
            '{"custom_id": "b", "resp',  # 잘린 줄
            "",
            "[1, 2]",  # JSON이지만 객체가 아님
            json.dumps({"custom_id": "c"}),
        ]
    )

    lines = list(batch_output.iter_output_lines(output))

    assert [line["custom_id"] for line in lines] == ["a", "c"]


def test_corrupt_output_line_fails_only_that_page(env):
    env.store[TEXT_KEY] = _text_batch_doc(
        {"uos-0": uos_context("정상"), "uos-1": uos_context("깨진줄")}
    )
    output = jsonl([ok_line("uos-0", FULL)]) + "\n" + '{"custom_id": "uos-1", "resp'

    result = asyncio.run(text_stage.process_text_batch_results(output, TEXT_KEY))

    assert result["sent"] == 1 and result["failed"] == 1
    assert "배치 응답 없음" in env.store[TEXT_KEY]["failed"]["uos-1"]
    context = env.store[TEXT_KEY]["contexts"]["uos-1"]
    assert result["failures"] == [
        f"{context['source_url']} ({env.store[TEXT_KEY]['failed']['uos-1']})"
    ]
    assert env.store[TEXT_KEY]["processed_at"]


def test_malformed_output_lines_fail_only_their_pages(env):
    """JSON 객체지만 배치 출력 구조가 아닌 줄도 해당 페이지만 실패로 기록"""
    env.store[TEXT_KEY] = _text_batch_doc(
        {
            "uos-0": uos_context("정상"),
            "uos-1": uos_context("response없음"),
            "uos-2": uos_context("choices없음"),
        }
    )
    output = jsonl(
        [
            ok_line("uos-0", FULL),
            {"unexpected": "custom_id 없음"},  # 어느 페이지인지 알 수 없어 무시
            {"custom_id": "uos-1"},
            {"custom_id": "uos-2", "response": {"status_code": 200, "body": {}}},
        ]
    )

    result = asyncio.run(text_stage.process_text_batch_results(output, TEXT_KEY))

    assert result["sent"] == 1 and result["failed"] == 2
    failed = env.store[TEXT_KEY]["failed"]
    assert failed["uos-1"].startswith("BatchResponseError")  # 상태 코드 없음
    assert failed["uos-2"] == "BatchResponseError: 응답 본문 형식 오류: choices 없음"
    assert env.store[TEXT_KEY]["processed_at"]


def test_retry_after_state_save_failure_does_not_repost(env, monkeypatch):
    env.store[TEXT_KEY] = _text_batch_doc({"uos-0": uos_context("바로전송")})
    output = jsonl([ok_line("uos-0", FULL)])

    def failing_save(states):
        raise RuntimeError("s3 down")

    monkeypatch.setattr(text_stage, "save_collector_state", failing_save)
    with pytest.raises(RuntimeError):
        asyncio.run(text_stage.process_text_batch_results(output, TEXT_KEY))
    assert len(env.posted) == 1
    assert env.store[TEXT_KEY]["backend_sent_at"]
    assert env.usage_logs == []  # 처리 완료 전에는 사용량을 기록하지 않음

    monkeypatch.setattr(text_stage, "save_collector_state", env.state_saves.append)
    asyncio.run(text_stage.process_text_batch_results(output, TEXT_KEY))

    assert len(env.posted) == 1  # 재처리 시 다시 전송하지 않음
    assert env.state_saves == [env.store[TEXT_KEY]["source_states"]]
    assert [log["custom_id"] for log in env.usage_logs] == ["uos-0"]


def test_retry_after_sent_marker_save_failure_reposts(env, monkeypatch):
    """백엔드 전송 성공 후 backend_sent_at 저장이 실패하면 재시도에서 다시 전송함

    의도된 동작: 백엔드가 source_url 유니크 제약으로 중복을 건너뛰고 나머지만 201로 저장하므로
    다시 보내도 중복 등록되지 않음 (전송 누락보다 재전송이 안전)
    """
    env.store[TEXT_KEY] = _text_batch_doc({"uos-0": uos_context("바로전송")})
    output = jsonl([ok_line("uos-0", FULL)])

    def failing_save(key, batch_doc):
        if batch_doc.get("backend_sent_at"):
            raise RuntimeError("s3 down")
        env.save(key, batch_doc)

    monkeypatch.setattr(finalize, "save_batch_context", failing_save)
    with pytest.raises(RuntimeError, match="s3 down"):
        asyncio.run(text_stage.process_text_batch_results(output, TEXT_KEY))
    assert len(env.posted) == 1
    assert "backend_sent_at" not in env.store[TEXT_KEY]
    assert env.state_saves == []  # 수집 상태는 처리 완료 전까지 갱신하지 않음

    monkeypatch.setattr(finalize, "save_batch_context", env.save)
    asyncio.run(text_stage.process_text_batch_results(output, TEXT_KEY))

    assert len(env.posted) == 2
    assert env.posted[0] == env.posted[1]  # 같은 목록 재전송
    assert env.store[TEXT_KEY]["backend_sent_at"]
    assert env.store[TEXT_KEY]["processed_at"]


def test_unfinished_text_batch_is_resubmitted_once(env):
    env.store[TEXT_KEY] = _text_batch_doc({"uos-0": uos_context("a")})
    meta = {"request_type": "text", "context_s3_key": TEXT_KEY}
    # expired: 일부 결과가 있어도 버리고 전체 재요청
    env.add_batch("batch-text", meta, jsonl([ok_line("uos-0", FULL)]), "expired")
    run = lambda batch_id: asyncio.run(
        dispatcher.process_completed_batch(batch_id, "text")
    )

    result = run("batch-text")

    new_batch_id = result["resubmitted"]
    created = env.created_batches[0]
    assert created["input_file_id"] == "file-text"  # 같은 입력 파일 재사용
    assert created["metadata"]["context_s3_key"] == TEXT_KEY
    assert created["metadata"]["request_type"] == "text"
    batch_doc = env.store[TEXT_KEY]
    assert batch_doc["batch_id"] == new_batch_id
    assert batch_doc["resubmit_count"] == 1
    assert batch_doc["previous_batches"] == [
        {"batch_id": "batch-text", "status": "expired"}
    ]
    assert [log["batch_id"] for log in env.usage_logs] == ["batch-text"]

    # 이전 배치 이벤트 중복 수신 시 다시 제출하지 않음
    assert run("batch-text")["skipped"] == "already_resubmitted"
    assert len(env.created_batches) == 1

    # 재제출한 배치도 실패하면 포기 (수집 상태 저장·전송 없음)
    env.add_batch(new_batch_id, meta, "", "failed")
    abandoned = run(new_batch_id)
    assert abandoned["abandoned"] == new_batch_id
    assert abandoned["failures"] == [
        context["source_url"] for context in env.store[TEXT_KEY]["contexts"].values()
    ]
    assert abandoned["failures"]
    assert env.store[TEXT_KEY]["abandoned_at"]
    assert len(env.created_batches) == 1
    assert env.posted == [] and env.state_saves == []
    assert run(new_batch_id)["skipped"] == "already_processed"


@pytest.mark.parametrize("status", ["failed", "expired", "cancelled"])
def test_unfinished_image_batch_resubmits_then_falls_back(env, status):
    _prepare_image_batch_doc(env)
    meta = {"request_type": "image", "context_s3_key": IMAGE_KEY}
    first_batch_id = env.store[IMAGE_KEY]["batch_id"]
    input_file_id = env.store[IMAGE_KEY]["input_file_id"]
    batches_before = len(env.created_batches)
    env.add_batch(first_batch_id, meta, "", status)

    result = asyncio.run(dispatcher.process_completed_batch(first_batch_id, "image"))

    new_batch_id = result["resubmitted"]
    assert len(env.created_batches) == batches_before + 1
    assert env.created_batches[-1]["input_file_id"] == input_file_id
    assert "processed_at" not in env.store[IMAGE_KEY]

    # 재제출한 배치도 실패하면 텍스트 단계 값만으로 전송
    env.add_batch(new_batch_id, meta, "", status)
    result = asyncio.run(dispatcher.process_completed_batch(new_batch_id, "image"))

    assert result["total"] == 3 and result["sent"] == 3
    assert env.store[IMAGE_KEY]["processed_at"]
    assert len(env.created_batches) == batches_before + 1


def test_in_progress_batch_is_skipped(env):
    env.add_batch(
        "b-run",
        {"request_type": "image", "context_s3_key": IMAGE_KEY},
        "",
        "finalizing",
    )
    assert asyncio.run(dispatcher.process_completed_batch("b-run", "image")) is None
    assert env.posted == []
    assert env.lock_history == []  # 진행 중인 배치는 잠금을 잡지 않음


def _response(status_code: int, content: bytes) -> requests.Response:
    response = requests.Response()
    response.status_code = status_code
    response.encoding = "utf-8"
    response._content = content
    return response


def _http_error(status_code: int) -> requests.HTTPError:
    return requests.HTTPError(
        response=_response(status_code, b'{"message": "invalid"}')
    )


def test_summarize_response_non_json_and_oversized():
    assert backend_client.summarize_response(_response(200, b"ok"))["body"] == "ok"
    big = _response(200, b'"' + b"a" * backend_client.MAX_RESPONSE_BODY_BYTES + b'"')
    assert (
        len(backend_client.summarize_response(big)["body"])
        < backend_client.MAX_RESPONSE_BODY_BYTES
    )


def test_backend_response_kept_when_reprocessed_after_send(env, monkeypatch):
    """전송 후 단계가 실패해 재시도돼도 처음 받은 백엔드 응답을 반환 (다시 전송하지 않음)"""
    env.store[TEXT_KEY] = _text_batch_doc({"uos-0": uos_context("전송됨")})
    output = jsonl([ok_line("uos-0", FULL)])

    def fail(states):
        raise RuntimeError("s3 down")

    with monkeypatch.context() as m:
        m.setattr(text_stage, "save_collector_state", fail)
        with pytest.raises(RuntimeError, match="s3 down"):
            asyncio.run(text_stage.process_text_batch_results(output, TEXT_KEY))
    result = asyncio.run(text_stage.process_text_batch_results(output, TEXT_KEY))

    assert len(env.posted) == 1
    assert result["backend_response"] == {
        "status_code": 201,
        "body": {"message": "등록됨"},
    }


def test_permanent_backend_rejection_stops_webhook_retry(env):
    env.store[TEXT_KEY] = _text_batch_doc({"uos-0": uos_context("거부됨")})
    env.post_error = _http_error(422)

    # 예외를 전파하지 않음 → 웹훅 200 → OpenAI 재전송 중단
    result = asyncio.run(
        text_stage.process_text_batch_results(jsonl([ok_line("uos-0", FULL)]), TEXT_KEY)
    )

    assert result["sent"] == 0 and result["backend_error"] == 422
    assert result["rejected"] == 1 and result["failed"] == 0
    assert result["backend_response"] == {
        "status_code": 422,
        "body": {"message": "invalid"},
        "servers": {settings.COMPETITIONS_API_URL: 422},
    }
    batch_doc = env.store[TEXT_KEY]
    assert batch_doc["backend_error"]["status_code"] == 422
    assert [c["title"] for c in batch_doc["unsent_competitions"]] == ["거부됨"]
    assert "backend_sent_at" not in batch_doc
    assert batch_doc["processed_at"]
    assert env.state_saves == [batch_doc["source_states"]]


@pytest.mark.parametrize("status_code", [401, 403, 429, 500])
def test_retryable_backend_errors_propagate(env, status_code):
    env.store[TEXT_KEY] = _text_batch_doc({"uos-0": uos_context("재시도")})
    env.post_error = _http_error(status_code)

    with pytest.raises(requests.HTTPError):
        asyncio.run(
            text_stage.process_text_batch_results(
                jsonl([ok_line("uos-0", FULL)]), TEXT_KEY
            )
        )
    assert "processed_at" not in env.store[TEXT_KEY]
    assert env.state_saves == []


# ---------- 여러 백엔드로 전송 ----------

URL_A = "https://a.test/batch"
URL_B = "https://b.test/batch"


@pytest.fixture
def two_backends(env, monkeypatch):
    monkeypatch.setattr(settings, "COMPETITIONS_API_URL", f"{URL_A},{URL_B}")
    env.store[TEXT_KEY] = _text_batch_doc({"uos-0": uos_context("공모전")})
    return env


def _process_text():
    return asyncio.run(
        text_stage.process_text_batch_results(jsonl([ok_line("uos-0", FULL)]), TEXT_KEY)
    )


def test_sends_same_competitions_to_all_backends(two_backends):
    env = two_backends
    result = _process_text()

    assert sorted(env.posted_urls) == [URL_A, URL_B]
    assert env.posted[0] == env.posted[1]
    # 두 곳에 보내도 건수는 게시물 기준
    assert result["sent"] == 1 and result["rejected"] == 0
    assert result["backend_response"] == {
        "status_code": 201,
        "body": {"message": "등록됨"},
    }
    assert env.store[TEXT_KEY]["backend_sent_at"]


@pytest.mark.parametrize("failing, healthy", [(URL_A, URL_B), (URL_B, URL_A)])
@pytest.mark.parametrize(
    "make_error, outcome",
    [
        (lambda: _http_error(503), 503),
        (lambda: requests.ConnectionError("down"), "실패 (ConnectionError)"),
    ],
)
def test_retry_sends_only_to_failed_backend(
    two_backends, failing, healthy, make_error, outcome
):
    """한 곳이 실패해도 다른 곳에는 전송되고, Lambda 재시도에서는 실패한 곳에만 다시 보냄"""
    env = two_backends
    env.url_errors[failing] = make_error()
    with pytest.raises(requests.RequestException) as raised:
        _process_text()

    assert sorted(env.posted_urls) == [URL_A, URL_B]
    assert raised.value.backend_servers == {failing: outcome, healthy: 201}
    batch_doc = env.store[TEXT_KEY]
    assert list(batch_doc["backend_accepted"]) == [healthy]
    assert "backend_sent_at" not in batch_doc and "processed_at" not in batch_doc
    assert env.state_saves == []

    env.posted_urls.clear()
    env.url_errors.clear()
    result = _process_text()

    assert env.posted_urls == [failing]
    assert result["sent"] == 1
    assert env.store[TEXT_KEY]["processed_at"]


def test_removing_failed_backend_from_settings_unblocks_processing(
    two_backends, monkeypatch
):
    """주소 하나를 설정에서 빼면 진행 중이던 문서도 남은 주소만으로 완료됨"""
    env = two_backends
    env.url_errors[URL_A] = requests.ConnectionError("서버 종료")
    with pytest.raises(requests.ConnectionError):
        _process_text()

    monkeypatch.setattr(settings, "COMPETITIONS_API_URL", URL_B)
    env.posted_urls.clear()
    result = _process_text()

    assert env.posted_urls == []  # 남은 주소는 앞선 시도에서 이미 받음
    assert result["sent"] == 1
    assert result["backend_response"]["status_code"] == 201
    assert env.store[TEXT_KEY]["processed_at"]


def test_one_backend_rejection_is_reported_with_all_results(two_backends):
    env = two_backends
    env.url_errors[URL_B] = _http_error(422)
    result = _process_text()

    assert result["sent"] == 0 and result["rejected"] == 1
    assert result["backend_response"] == {
        "status_code": 422,
        "body": {"message": "invalid"},
        "servers": {URL_A: 201, URL_B: 422},
    }
    batch_doc = env.store[TEXT_KEY]
    assert batch_doc["backend_error"]["servers"] == {URL_A: 201, URL_B: 422}
    assert len(batch_doc["unsent_competitions"]) == 1
    assert batch_doc["unsent_servers"] == [URL_B]  # 이미 받은 곳은 재전송 대상이 아님
    assert batch_doc["processed_at"]


def test_rejection_on_retry_excludes_previously_accepted_backend(two_backends):
    """앞선 시도에서 한 곳이 받은 문서를 재시도하다 나머지가 거부해도 받은 곳은 재전송 대상에서 제외"""
    env = two_backends
    env.url_errors[URL_B] = _http_error(503)
    with pytest.raises(requests.HTTPError):
        _process_text()

    env.posted_urls.clear()
    env.url_errors[URL_B] = _http_error(422)
    result = _process_text()

    assert env.posted_urls == [URL_B]
    assert result["rejected"] == 1
    assert result["backend_response"]["servers"] == {URL_A: 201, URL_B: 422}
    batch_doc = env.store[TEXT_KEY]
    assert batch_doc["unsent_servers"] == [URL_B]
    assert batch_doc["processed_at"]


@pytest.mark.parametrize("rejecting, failing", [(URL_A, URL_B), (URL_B, URL_A)])
@pytest.mark.parametrize(
    "make_error, outcome",
    [
        (lambda: _http_error(503), 503),
        (lambda: requests.ConnectionError("down"), "실패 (ConnectionError)"),
    ],
)
def test_retryable_failure_takes_priority_over_rejection(
    two_backends, rejecting, failing, make_error, outcome
):
    """한 곳은 거부, 한 곳은 일시적 오류면 재시도로 해결될 수 있으므로 예외 전파"""
    env = two_backends
    error = make_error()
    env.url_errors.update({rejecting: _http_error(422), failing: error})
    with pytest.raises(requests.RequestException) as raised:
        _process_text()

    assert raised.value is error
    assert error.backend_servers == {rejecting: 422, failing: outcome}
    assert "processed_at" not in env.store[TEXT_KEY]


def test_cancellation_is_not_treated_as_backend_failure(two_backends):
    """작업 취소(Exception이 아닌 예외)는 다른 곳의 전송 실패에 가려지지 않고 그대로 전파"""
    env = two_backends
    env.url_errors.update({URL_A: _http_error(503), URL_B: asyncio.CancelledError()})
    with pytest.raises(asyncio.CancelledError):
        _process_text()
    assert "processed_at" not in env.store[TEXT_KEY]


def test_accepted_record_save_failure_keeps_original_error(two_backends, monkeypatch):
    env = two_backends
    env.url_errors[URL_B] = _http_error(503)

    def failing_save(key, batch_doc):
        raise RuntimeError("s3 down")

    monkeypatch.setattr(finalize, "save_batch_context", failing_save)
    with pytest.raises(requests.HTTPError):
        _process_text()


def test_submit_without_text_requests_processes_immediately(env, monkeypatch):
    class PrefilledSource(Source):
        name = "uos"

        async def collect(self, start, end, state):
            return [{"source_url": "https://www.uos.ac.kr/파서값"}], {"cursor": 9}

        def build_request(self, index, page):
            # 파서가 모든 필드를 채워 텍스트 요청이 필요 없는 페이지
            context = uos_context("파서값")
            context.pop("has_text_request")
            context["prefilled"] = {k: v for k, v in FULL.items() if k != "title"}
            context["keys"] = []
            return "uos-0", context, None

    monkeypatch.setattr(collection, "SOURCES", {"uos": PrefilledSource()})
    monkeypatch.setattr(collection, "load_collector_state", lambda: {})
    run_at = datetime(2026, 11, 29, 12, tzinfo=settings.TIMEZONE)

    result = asyncio.run(collection.run_scheduled_collection(run_at))

    assert result["batch_id"] is None and env.created_batches == []
    assert result["processed"]["sent"] == 1
    assert [[c["title"] for c in batch] for batch in env.posted] == [["파서값"]]
    assert env.state_saves == [{"uos": {"cursor": 9}}]
    assert env.store[result["context_s3_key"]]["processed_at"]


# ---------- 이미지 로드 실패 시 base64 재시도 ----------

B64_KEY = IMAGE_KEY.removesuffix(".json") + "_b64.json"


def fetch_error_line(custom_id: str) -> dict:
    return {
        "custom_id": custom_id,
        "error": None,
        "response": {
            "status_code": 400,
            "body": {
                "error": {
                    "code": "invalid_image_url",
                    "message": "Error while downloading https://x/c.png",
                }
            },
        },
    }


@pytest.mark.parametrize(
    "line, expected",
    [
        (fetch_error_line("a"), True),
        (
            {
                "response": {
                    "status_code": 400,
                    "body": {
                        "error": {"code": None, "message": "Timeout while downloading"}
                    },
                }
            },
            True,
        ),
        (
            {
                "response": {
                    "status_code": 400,
                    "body": {"error": {"code": "invalid_image"}},
                }
            },
            True,
        ),
        (
            {
                "response": {
                    "status_code": 400,
                    "body": {"error": {"code": "context_length_exceeded"}},
                }
            },
            False,
        ),
        (ok_line("a", FULL), False),
        (
            {
                "error": {"code": "batch_expired", "message": "expired"},
                "response": None,
            },
            False,
        ),
    ],
)
def test_is_image_fetch_error(line, expected):
    assert batch_output.is_image_fetch_error(line) is expected


@pytest.fixture
def base64_images(monkeypatch):
    """d.png 등 지정한 URL은 변환 실패, 나머지는 data URL로 변환"""
    failing = set()

    def fake_convert(url):
        if url in failing:
            raise OSError("cannot identify image")
        return f"data:image/png;base64,{url}"

    monkeypatch.setattr(base64_retry, "to_base64_data_url", fake_convert)
    return failing


def _image_output(env) -> str:
    keys_of = lambda cid: env.store[IMAGE_KEY]["contexts"][cid]["keys"]
    return jsonl(
        [
            ok_line("uos-1", empty(keys_of("uos-1"), application_end_at="2099-03-01")),
            fetch_error_line("uos-2"),
            ok_line("uos-3", empty(keys_of("uos-3"), application_end_at="2020-01-01")),
        ]
    )


def test_image_fetch_failure_is_retried_with_base64(env, base64_images):
    _prepare_image_batch_doc(env)
    batches_before = len(env.created_batches)

    result = asyncio.run(
        image_stage.process_image_batch_results(_image_output(env), IMAGE_KEY)
    )

    # uos-2는 재시도 배치로 넘어가 이번 전송에서 제외, uos-3은 마감 지나 필터링
    assert result["sent"] == 1 and result["base64_retry_requests"] == 1
    assert result["base64_context_s3_key"] == B64_KEY
    assert result["text_context_key"] == TEXT_KEY
    assert [c["title"] for c in env.posted[-1]] == ["이미지로채움"]
    assert len(env.created_batches) == batches_before + 1
    created = env.created_batches[-1]
    assert created["metadata"] == {
        **created["metadata"],
        "request_type": "image",
        "context_s3_key": B64_KEY,
    }
    (line,) = [json.loads(row) for row in env.uploaded[-1].splitlines()]
    assert line["custom_id"] == "uos-2"
    assert line["body"]["messages"][1]["content"] == [
        {"type": "image_url", "image_url": {"url": "data:image/png;base64,c.png"}}
    ]

    retry_batch_doc = env.store[B64_KEY]
    assert retry_batch_doc["base64_retry"] is True
    assert retry_batch_doc["image_context_key"] == IMAGE_KEY
    assert list(retry_batch_doc["contexts"]) == ["uos-2"]
    assert env.store[IMAGE_KEY]["base64_custom_ids"] == ["uos-2"]

    # base64 재시도에서도 실패하면 더 재시도하지 않고 텍스트 단계 값으로 전송
    result = asyncio.run(
        image_stage.process_image_batch_results(
            jsonl([fetch_error_line("uos-2")]), B64_KEY
        )
    )
    assert result["sent"] == 1 and result["base64_retry_requests"] == 0
    assert result["base64_context_s3_key"] is None
    assert result["text_context_key"] == TEXT_KEY
    assert [c["title"] for c in env.posted[-1]] == ["이미지실패"]
    assert len(env.created_batches) == batches_before + 1


def test_unconvertible_images_fall_back_to_text_fields(env, base64_images):
    _prepare_image_batch_doc(env)
    base64_images.add("c.png")
    batches_before = len(env.created_batches)

    result = asyncio.run(
        image_stage.process_image_batch_results(_image_output(env), IMAGE_KEY)
    )

    assert result["base64_retry_requests"] == 0
    assert sorted(c["title"] for c in env.posted[-1]) == ["이미지로채움", "이미지실패"]
    assert len(env.created_batches) == batches_before


def test_oversized_base64_request_falls_back(env, base64_images, monkeypatch):
    monkeypatch.setattr(base64_retry, "MAX_REQUEST_BYTES", 10)
    _prepare_image_batch_doc(env)
    batches_before = len(env.created_batches)

    result = asyncio.run(
        image_stage.process_image_batch_results(_image_output(env), IMAGE_KEY)
    )

    assert result["base64_retry_requests"] == 0 and result["sent"] == 2
    assert len(env.created_batches) == batches_before


def test_base64_retry_not_resubmitted_on_reprocess(env, base64_images):
    _prepare_image_batch_doc(env)
    batches_before = len(env.created_batches)
    output = _image_output(env)

    env.post_error = RuntimeError("backend down")
    with pytest.raises(RuntimeError):
        asyncio.run(image_stage.process_image_batch_results(output, IMAGE_KEY))
    assert len(env.created_batches) == batches_before + 1

    env.post_error = None
    result = asyncio.run(image_stage.process_image_batch_results(output, IMAGE_KEY))

    assert len(env.created_batches) == batches_before + 1  # 다시 제출하지 않음
    assert result["base64_retry_requests"] == 1
    assert [c["title"] for c in env.posted[-1]] == ["이미지로채움"]


# ---------- 실제 단계 처리 결과를 메일 한 통으로 알림 ----------


@pytest.fixture
def mails(env, monkeypatch):
    """발행된 메일 (주제 ARN, 내용). 보관한 결과는 컨텍스트 문서와 같은 env.store에 저장"""

    class FakeS3:
        def get_object(self, Bucket, Key):
            if Key not in env.store:
                raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
            return {"Body": io.BytesIO(json.dumps(env.store[Key]).encode())}

        def put_object(self, Bucket, Key, Body, **kwargs):
            env.store[Key] = json.loads(Body)

        def delete_object(self, Bucket, Key):
            env.store.pop(Key, None)

    published = []

    def publish(TopicArn, Subject, Message):
        published.append((TopicArn, json.loads(Message)))

    monkeypatch.setattr(batch_context, "_s3", FakeS3())
    monkeypatch.setattr(pending_results, "_s3", FakeS3())
    monkeypatch.setattr(notification, "_sns_client", SimpleNamespace(publish=publish))
    monkeypatch.setattr(settings, "SNS_ON_SUCCESS_ARN", "success")
    monkeypatch.setattr(settings, "SNS_ON_FAILURE_ARN", "failure")
    return published


def _run_stage(process, output: str, context_key: str) -> dict:
    result = asyncio.run(process(output, context_key))
    notification.notify_result(result, [f"s3://logs/{context_key}"])
    return result


def _run_text_stage(env) -> dict:
    """본문만으로 전송되는 게시물 1건 + 이미지 단계로 넘어가는 게시물 2건"""
    env.store[TEXT_KEY] = _text_batch_doc(
        {
            "uos-0": uos_context("본문만"),
            "uos-1": uos_context("이미지로채움", ["b.png"]),
            "uos-2": uos_context("이미지실패", ["c.png"]),
        }
    )
    output = jsonl(
        [
            ok_line("uos-0", FULL),
            ok_line("uos-1", empty(UOS_KEYS, summary="요약1")),
            ok_line("uos-2", empty(UOS_KEYS, summary="요약2")),
        ]
    )
    return _run_stage(text_stage.process_text_batch_results, output, TEXT_KEY)


def _image_lines(env, *custom_ids: str) -> list[dict]:
    contexts = env.store[IMAGE_KEY]["contexts"]
    return [
        ok_line(cid, empty(contexts[cid]["keys"], application_end_at="2099-03-01"))
        for cid in custom_ids
    ]


def _pending_keys(env) -> list[str]:
    return [key for key in env.store if "/pending_results/" in key]


def test_text_and_image_stages_send_one_mail(env, mails):
    text = _run_text_stage(env)
    assert text["sent"] == 1 and len(env.posted) == 1
    assert mails == [] and len(_pending_keys(env)) == 1

    output = jsonl(_image_lines(env, "uos-1", "uos-2"))
    image = _run_stage(image_stage.process_image_batch_results, output, IMAGE_KEY)

    assert image["sent"] == 2 and len(env.posted) == 2
    ((topic, message),) = mails
    assert topic == "success"
    assert message == {
        "text_status_code": 201,
        "image_status_code": 201,
        "success_count": 3,
        "failed_count": 0,
        "body": [{"message": "등록됨"}, {"message": "등록됨"}],
        "log_files": [f"s3://logs/{TEXT_KEY}", f"s3://logs/{IMAGE_KEY}"],
    }
    assert _pending_keys(env) == []


def _all_filtered_message(count: int, *context_keys: str) -> dict:
    return {
        "message": "수집된 게시물이 모두 필터링되어 보낼 게시물이 없습니다.",
        "filtered_count": count,
        "log_files": [f"s3://logs/{key}" for key in context_keys],
    }


def _filtered_line(custom_id: str, keys: list[str]) -> dict:
    return ok_line(custom_id, empty(keys, application_end_at="2020-01-01"))


def test_mail_when_text_stage_filters_every_page(env, mails):
    """이미지가 있어도 텍스트 단계에서 걸러지면 이미지 배치를 기다리지 않고 바로 알림"""
    env.store[TEXT_KEY] = _text_batch_doc(
        {"uos-0": uos_context("마감"), "uos-1": uos_context("마감2", ["b.png"])}
    )
    output = jsonl([_filtered_line(cid, UOS_KEYS) for cid in ("uos-0", "uos-1")])
    result = _run_stage(text_stage.process_text_batch_results, output, TEXT_KEY)

    assert (result["sent"], result["filtered"], result["image_requests"]) == (0, 2, 0)
    assert env.posted == []
    assert mails == [("success", _all_filtered_message(2, TEXT_KEY))]


def test_mail_when_remaining_pages_are_filtered_in_later_stages(
    env, mails, base64_images
):
    """다음 단계로 넘긴 게시물은 필터링된 건수에 중복해서 세지 않음"""
    env.store[TEXT_KEY] = _text_batch_doc(
        {
            "uos-0": uos_context("마감"),
            "uos-1": uos_context("이미지에서마감", ["b.png"]),
            "uos-2": uos_context("재시도에서마감", ["c.png"]),
        }
    )
    output = jsonl(
        [
            _filtered_line("uos-0", UOS_KEYS),
            ok_line("uos-1", empty(UOS_KEYS, summary="요약1")),
            ok_line("uos-2", empty(UOS_KEYS, summary="요약2")),
        ]
    )
    text = _run_stage(text_stage.process_text_batch_results, output, TEXT_KEY)
    keys = {cid: c["keys"] for cid, c in env.store[IMAGE_KEY]["contexts"].items()}
    output = jsonl([_filtered_line("uos-1", keys["uos-1"]), fetch_error_line("uos-2")])
    image = _run_stage(image_stage.process_image_batch_results, output, IMAGE_KEY)
    assert mails == []

    output = jsonl([_filtered_line("uos-2", keys["uos-2"])])
    retry = _run_stage(image_stage.process_image_batch_results, output, B64_KEY)

    assert [result["filtered"] for result in (text, image, retry)] == [1, 1, 1]
    assert env.posted == []
    assert mails == [
        ("success", _all_filtered_message(3, TEXT_KEY, IMAGE_KEY, B64_KEY))
    ]
    assert _pending_keys(env) == []


def test_mail_waits_for_base64_retry_stage(env, mails, base64_images):
    _run_text_stage(env)
    output = jsonl([*_image_lines(env, "uos-1"), fetch_error_line("uos-2")])
    _run_stage(image_stage.process_image_batch_results, output, IMAGE_KEY)
    assert mails == [] and len(env.posted) == 2

    output = jsonl([fetch_error_line("uos-2")])
    _run_stage(image_stage.process_image_batch_results, output, B64_KEY)

    ((topic, message),) = [mail for mail in mails if mail[0] == "success"]
    assert message["success_count"] == 3 and len(message["body"]) == 3
    assert message["log_files"] == [
        f"s3://logs/{key}" for key in (TEXT_KEY, IMAGE_KEY, B64_KEY)
    ]
    assert _pending_keys(env) == []


def test_image_stage_retry_still_merges_text_result(env, mails):
    """이미지 단계가 백엔드 오류로 재시도돼도 보관한 텍스트 결과를 잃지 않음"""
    _run_text_stage(env)
    output = jsonl(_image_lines(env, "uos-1", "uos-2"))
    env.post_error = RuntimeError("backend down")
    with pytest.raises(RuntimeError):
        _run_stage(image_stage.process_image_batch_results, output, IMAGE_KEY)
    assert mails == [] and len(_pending_keys(env)) == 1

    env.post_error = None
    _run_stage(image_stage.process_image_batch_results, output, IMAGE_KEY)
    ((topic, message),) = mails
    assert topic == "success" and message["success_count"] == 3


def test_final_image_stage_failure_is_merged_with_text_success(env, mails, monkeypatch):
    """배치 처리에서 난 예외만으로 어느 단계가 몇 건 실패했는지 알림에 담음"""
    monkeypatch.setattr(notification, "_is_last_attempt", lambda context: True)
    _run_text_stage(env)
    metadata = {"request_type": "image", "context_s3_key": IMAGE_KEY}
    env.add_batch("b-image", metadata, jsonl(_image_lines(env, "uos-1", "uos-2")))
    env.post_error = BackendResponseError("x", response=_response(503, b"down"))

    with pytest.raises(BackendResponseError) as raised:
        asyncio.run(dispatcher.process_completed_batch("b-image", "image"))
    assert notification.notify_error(raised.value, {}, None, [])

    messages = dict(mails)
    assert messages["failure"]["status_code"] == 503
    success = messages["success"]
    assert (success["text_status_code"], success["image_status_code"]) == (201, 503)
    assert (success["success_count"], success["failed_count"]) == (1, 2)
    assert _pending_keys(env) == []


def _fail_batch(env, batch_id, request_type, context_key, output="") -> Exception:
    """배치 처리가 마지막 시도까지 예외로 끝난 것으로 알림"""
    metadata = {"request_type": request_type, "context_s3_key": context_key}
    env.add_batch(batch_id, metadata, output)
    with pytest.raises(Exception) as raised:
        asyncio.run(dispatcher.process_completed_batch(batch_id, request_type))
    assert notification.notify_error(raised.value, {}, None, [])
    return raised.value


@pytest.fixture
def last_attempt(monkeypatch):
    monkeypatch.setattr(notification, "_is_last_attempt", lambda context: True)


def _counts(message: dict) -> tuple[int, int]:
    return message["success_count"], message["failed_count"]


def _fail_output_parsing(monkeypatch):
    """배치 결과를 읽는 단계(백엔드 전송 전)에서 실패"""

    def broken(text):
        raise ValueError("broken output")

    monkeypatch.setattr(dispatcher, "iter_output_lines", broken)


def test_image_failure_before_post_counts_only_image_pages(
    env, mails, last_attempt, monkeypatch
):
    """텍스트 단계에서 이미 실패로 센 페이지는 이미지 단계의 실패 건수에 다시 넣지 않음"""
    env.store[TEXT_KEY] = _text_batch_doc(
        {
            "uos-0": uos_context("본문만"),
            "uos-1": uos_context("이미지", ["b.png"]),
            "uos-2": uos_context("응답없음", ["c.png"]),
        }
    )
    output = jsonl(
        [ok_line("uos-0", FULL), ok_line("uos-1", empty(UOS_KEYS, summary="요약"))]
    )
    text = _run_stage(text_stage.process_text_batch_results, output, TEXT_KEY)
    assert (text["sent"], text["failed"], text["image_requests"]) == (1, 1, 1)

    _fail_output_parsing(monkeypatch)
    _fail_batch(env, "b-image", "image", IMAGE_KEY)

    success = [message for topic, message in mails if topic == "success"][0]
    # 전체 3건 = 텍스트에서 등록 1 + 텍스트에서 실패 1 + 이미지에서 실패 1
    assert _counts(success) == (1, 2)
    assert success["image_status_code"] == "실패 (ValueError)"


def test_image_failure_before_post_excludes_base64_pages(
    env, mails, base64_images, last_attempt, monkeypatch
):
    """base64 재시도로 넘긴 페이지는 재시도 단계에서만 셈"""
    _run_text_stage(env)
    env.post_error = RuntimeError("backend down")
    output = jsonl([*_image_lines(env, "uos-1"), fetch_error_line("uos-2")])
    with pytest.raises(RuntimeError):
        asyncio.run(image_stage.process_image_batch_results(output, IMAGE_KEY))
    env.post_error = None

    with monkeypatch.context() as patch:
        _fail_output_parsing(patch)
        _fail_batch(env, "b-image", "image", IMAGE_KEY)
    output = jsonl([fetch_error_line("uos-2")])
    _run_stage(image_stage.process_image_batch_results, output, B64_KEY)

    (success,) = [message for topic, message in mails if topic == "success"]
    assert _counts(success) == (2, 1)  # 텍스트 1 + base64 1 등록, 이미지 1 실패
    assert success["image_base64_status_code"] == 201


def test_text_failure_before_post_excludes_image_pages(
    env, mails, last_attempt, monkeypatch
):
    """이미지 배치를 제출한 뒤의 재시도에서 전송 전에 실패해도 이미지 페이지를 두 번 세지 않음"""
    env.post_error = RuntimeError("backend down")
    with pytest.raises(RuntimeError):
        _run_text_stage(env)
    env.post_error = None

    with monkeypatch.context() as patch:
        _fail_output_parsing(patch)
        _fail_batch(env, "b-text", "text", TEXT_KEY)
    output = jsonl(_image_lines(env, "uos-1", "uos-2"))
    _run_stage(image_stage.process_image_batch_results, output, IMAGE_KEY)

    (success,) = [message for topic, message in mails if topic == "success"]
    assert _counts(success) == (2, 1)
    assert success["text_status_code"] == "실패 (ValueError)"


def test_failure_after_post_reports_registered_competitions(
    env, mails, last_attempt, monkeypatch
):
    """백엔드 등록 뒤 수집 상태 저장에 실패해도 등록된 게시물을 실패로 세지 않음"""

    def state_error(states):
        raise RuntimeError("s3 down")

    monkeypatch.setattr(text_stage, "save_collector_state", state_error)
    env.store[TEXT_KEY] = _text_batch_doc(
        {"uos-0": uos_context("본문만"), "uos-1": uos_context("응답없음")}
    )
    env.store[TEXT_KEY]["source_states"] = {"uos": {"x": 1}}
    _fail_batch(env, "b-text", "text", TEXT_KEY, jsonl([ok_line("uos-0", FULL)]))

    assert len(env.posted) == 1
    messages = dict(mails)
    assert messages["failure"]["responsePayload"]["errorMessage"] == "s3 down"
    assert _counts(messages["success"]) == (1, 1)
    assert messages["success"]["text_status_code"] == 201
    assert messages["success"]["body"] == {"message": "등록됨"}


def test_exception_rejecting_attributes_is_not_replaced(env):
    """속성을 붙일 수 없는 예외도 원래 예외 그대로 전파 (재시도·알림 유지)"""

    @dataclass(frozen=True)
    class FrozenError(Exception):
        reason: str

    env.store[TEXT_KEY] = _text_batch_doc({"uos-0": uos_context("본문만")})
    metadata = {"request_type": "text", "context_s3_key": TEXT_KEY}
    env.add_batch("b-text", metadata, jsonl([ok_line("uos-0", FULL)]))
    env.post_error = FrozenError("down")
    with pytest.raises(Exception) as raised:
        asyncio.run(dispatcher.process_completed_batch("b-text", "text"))
    assert raised.type is FrozenError
    assert env.locks == set()


# ---------- 배치 사용량 기록 ----------


def test_log_batch_usage():
    records = []
    usage = {
        "prompt_tokens": 1000,
        "completion_tokens": 50,
        "total_tokens": 1050,
        "prompt_tokens_details": {"cached_tokens": 800},
        "completion_tokens_details": {"reasoning_tokens": 20},
    }
    success = ok_line("uos-0", FULL)
    success["response"]["body"].update(
        usage=usage, model="gpt-test-snapshot", created=1764370900
    )
    failed = {
        "custom_id": "uos-1",
        "response": {
            "status_code": 400,
            "body": {"error": {"code": "invalid_request_error"}},
        },
        "error": None,
    }
    expired = {
        "custom_id": "uos-2",
        "response": None,
        "error": {"code": "batch_expired", "message": "..."},
    }

    original = batch_output.write_gpt_usage_log
    batch_output.write_gpt_usage_log = lambda usage, **kw: records.append((usage, kw))
    try:
        batch_output.log_batch_usage(
            [success, failed, expired],
            {"uos-0": uos_context("a"), "uos-1": uos_context("b")},
            "text",
            "batch-1",
            1764370800,
        )
    finally:
        batch_output.write_gpt_usage_log = original

    (ok_usage, ok_kw), (_, failed_kw), (none_usage, expired_kw) = records
    assert ok_usage.prompt_tokens_details.cached_tokens == 800
    assert ok_kw["status"] == "success" and ok_kw["error_type"] is None
    assert ok_kw["model"] == "gpt-test-snapshot"
    assert ok_kw["batch_id"] == "batch-1" and ok_kw["custom_id"] == "uos-0"
    assert ok_kw["source_url"] == "https://www.uos.ac.kr/a"
    assert (ok_kw["ended_at"] - ok_kw["started_at"]).total_seconds() == 100
    assert failed_kw["error_type"] == "invalid_request_error"
    assert none_usage is None and expired_kw["error_type"] == "batch_expired"
    assert expired_kw["source_url"] is None and expired_kw["ended_at"] is None


def test_usage_logged_once_after_processing(env):
    env.store[TEXT_KEY] = _text_batch_doc({"uos-0": uos_context("바로전송")})
    output = jsonl([ok_line("uos-0", FULL)])

    env.post_error = RuntimeError("backend down")
    with pytest.raises(RuntimeError):
        asyncio.run(text_stage.process_text_batch_results(output, TEXT_KEY))
    assert env.usage_logs == []  # 실패 시 기록하지 않음 (재처리 때 중복 방지)

    env.post_error = None
    asyncio.run(text_stage.process_text_batch_results(output, TEXT_KEY, 1764370800))
    asyncio.run(text_stage.process_text_batch_results(output, TEXT_KEY, 1764370800))

    assert [log["custom_id"] for log in env.usage_logs] == ["uos-0"]
    assert env.usage_logs[0]["batch_id"] == "batch-text"


# ---------- 웹훅 엔드포인트 등록 ----------


class FakeWebhooks:
    def __init__(self, endpoints=None, fail=False):
        self.endpoints = endpoints or []
        self.calls = []
        self.fail = fail

    def list(self):
        async def gen():
            if self.fail:
                raise RuntimeError("api error")
            for endpoint in self.endpoints:
                yield endpoint

        return gen()

    async def create(self, **kwargs):
        self.calls.append(("create", kwargs))
        return SimpleNamespace(id="we_new", **kwargs)

    async def update(self, endpoint_id, **kwargs):
        self.calls.append(("update", endpoint_id, kwargs))


@pytest.fixture
def gateway(monkeypatch):
    base = "https://abc.execute-api.ap-northeast-2.amazonaws.com/prod/"
    monkeypatch.setattr(settings, "LAMBDA_API_GATEWAY_URL", base)
    return base.rstrip("/")


def _use_webhooks(monkeypatch, webhooks):
    monkeypatch.setattr(batch_webhooks, "client", SimpleNamespace(webhooks=webhooks))


def test_ensure_batch_webhook_without_url(monkeypatch):
    monkeypatch.setattr(settings, "LAMBDA_API_GATEWAY_URL", None)
    webhooks = FakeWebhooks()
    _use_webhooks(monkeypatch, webhooks)
    assert asyncio.run(batch_webhooks.ensure_batch_webhook("text")) is None
    assert webhooks.calls == []


def test_ensure_batch_webhook_creates(monkeypatch, gateway):
    webhooks = FakeWebhooks()
    _use_webhooks(monkeypatch, webhooks)
    assert asyncio.run(batch_webhooks.ensure_batch_webhook("image")) == "we_new"
    _, kwargs = webhooks.calls[0]
    assert kwargs["url"] == gateway + "/webhook/openai/images"
    assert kwargs["event_types"] == batch_webhooks.BATCH_WEBHOOK_EVENTS


def test_ensure_batch_webhook_existing(monkeypatch, gateway):
    complete = SimpleNamespace(
        id="we_text",
        url=gateway + "/webhook/openai/text/",
        event_types=batch_webhooks.BATCH_WEBHOOK_EVENTS,
    )
    partial = SimpleNamespace(
        id="we_image",
        url=gateway + "/webhook/openai/images",
        event_types=["batch.completed"],
    )
    webhooks = FakeWebhooks([complete, partial])
    _use_webhooks(monkeypatch, webhooks)

    assert asyncio.run(batch_webhooks.ensure_batch_webhook("text")) == "we_text"
    assert webhooks.calls == []
    assert asyncio.run(batch_webhooks.ensure_batch_webhook("image")) == "we_image"
    assert webhooks.calls[0][0] == "update"
    assert set(webhooks.calls[0][2]["event_types"]) == set(
        batch_webhooks.BATCH_WEBHOOK_EVENTS
    )


def test_ensure_batch_webhook_swallows_errors(monkeypatch, gateway):
    _use_webhooks(monkeypatch, FakeWebhooks(fail=True))
    assert asyncio.run(batch_webhooks.ensure_batch_webhook("text")) is None

import asyncio
import base64
from datetime import datetime, timedelta
import hashlib
import hmac
import json
import time
from types import SimpleNamespace

from openai import AsyncOpenAI
import pytest

from api import batch_task, webhook
from config.settings import (
    PIPELINE_REQUIRED_SETTINGS,
    MissingSettingsError,
    settings,
)
from llm import openai_client
import main

TEXT_SECRET = "whsec_" + base64.b64encode(b"text-secret").decode()
IMAGE_SECRET = "whsec_" + base64.b64encode(b"image-secret").decode()


def signed_headers(body: str, secret: str, lower: bool = True) -> dict:
    webhook_id = "wh_123"
    timestamp = str(int(time.time()))
    key = base64.b64decode(secret[len("whsec_") :])
    signature = base64.b64encode(
        hmac.new(
            key, f"{webhook_id}.{timestamp}.{body}".encode(), hashlib.sha256
        ).digest()
    ).decode()
    headers = {
        "webhook-id": webhook_id,
        "webhook-timestamp": timestamp,
        "webhook-signature": f"v1,{signature}",
    }
    if not lower:  # REST API(v1)는 헤더 대소문자를 그대로 전달
        headers = {key.title(): value for key, value in headers.items()}
    return headers


def batch_body(event_type: str = "batch.completed", batch_id: str = "batch_1") -> str:
    return json.dumps(
        {
            "id": "evt_1",
            "object": "event",
            "created_at": int(time.time()),
            "type": event_type,
            "data": {"id": batch_id},
        }
    )


def http_v2_event(path: str, body: str, headers: dict, method: str = "POST") -> dict:
    return {
        "version": "2.0",
        "rawPath": path,
        "headers": headers,
        "body": body,
        "isBase64Encoded": False,
        "requestContext": {"http": {"method": method}},
    }


def rest_v1_event(path: str, body: str, headers: dict) -> dict:
    return {
        "path": path,
        "httpMethod": "POST",
        "headers": headers,
        "body": base64.b64encode(body.encode()).decode(),
        "isBase64Encoded": True,
        "requestContext": {},
    }


FUNCTION_ARN = "arn:aws:lambda:ap-northeast-2:123:function:giut-ai:prod"
CONTEXT = SimpleNamespace(invoked_function_arn=FUNCTION_ARN)


@pytest.fixture
def processed(monkeypatch):
    """웹훅이 비동기 처리로 넘긴 (batch_id, request_type) 목록"""
    calls = []

    def fake_enqueue(lambda_context, batch_id, request_type, event_id):
        assert lambda_context is CONTEXT and event_id == "evt_1"
        calls.append((batch_id, request_type))

    monkeypatch.setattr(openai_client, "client", AsyncOpenAI(api_key="test"))
    monkeypatch.setattr(webhook, "enqueue_batch_task", fake_enqueue)
    monkeypatch.setattr(settings, "OPENAI_WEBHOOK_SECRET_TEXT", TEXT_SECRET)
    monkeypatch.setattr(settings, "OPENAI_WEBHOOK_SECRET_IMAGE", IMAGE_SECRET)
    monkeypatch.setattr(main, "flush_logs", lambda: None)
    return calls


@pytest.mark.parametrize(
    "path, secret, request_type",
    [
        ("/webhook/openai/text", TEXT_SECRET, "text"),
        ("/prod/webhook/openai/images/", IMAGE_SECRET, "image"),
    ],
)
def test_webhook_routes_by_path(processed, path, secret, request_type):
    body = batch_body()
    response = main.lambda_handler(
        http_v2_event(path, body, signed_headers(body, secret)), CONTEXT
    )

    assert response["statusCode"] == 200
    assert json.loads(response["body"])["queued"] is True
    assert processed == [("batch_1", request_type)]


def test_webhook_rest_api_base64_body(processed):
    body = batch_body()
    event = rest_v1_event(
        "/webhook/openai/text", body, signed_headers(body, TEXT_SECRET, lower=False)
    )

    assert main.lambda_handler(event, CONTEXT)["statusCode"] == 200
    assert processed == [("batch_1", "text")]


def test_webhook_rejects_other_endpoint_secret(processed):
    body = batch_body()
    # 이미지 엔드포인트 시크릿으로 서명된 요청이 /text로 온 경우
    event = http_v2_event(
        "/webhook/openai/text", body, signed_headers(body, IMAGE_SECRET)
    )

    assert main.lambda_handler(event, CONTEXT)["statusCode"] == 401
    assert processed == []


def test_webhook_rejects_missing_signature(processed):
    event = http_v2_event("/webhook/openai/text", batch_body(), {})

    assert main.lambda_handler(event, CONTEXT)["statusCode"] == 401
    assert processed == []


@pytest.mark.parametrize(
    "path, method, status",
    [("/webhook/openai/unknown", "POST", 404), ("/webhook/openai/text", "GET", 405)],
)
def test_webhook_bad_route(processed, path, method, status):
    event = http_v2_event(path, "", {}, method=method)

    assert main.lambda_handler(event, CONTEXT)["statusCode"] == status


def test_webhook_ignores_non_batch_event(processed):
    body = batch_body(event_type="response.completed")
    event = http_v2_event(
        "/webhook/openai/text", body, signed_headers(body, TEXT_SECRET)
    )

    assert main.lambda_handler(event, CONTEXT)["statusCode"] == 200
    assert processed == []


def test_webhook_enqueue_error_returns_500(processed, monkeypatch):
    def boom(lambda_context, batch_id, request_type, event_id):
        raise RuntimeError("lambda invoke failed")

    monkeypatch.setattr(webhook, "enqueue_batch_task", boom)
    body = batch_body()
    event = http_v2_event(
        "/webhook/openai/text", body, signed_headers(body, TEXT_SECRET)
    )

    # 500을 반환해야 OpenAI가 웹훅을 재전송함
    assert main.lambda_handler(event, CONTEXT)["statusCode"] == 500


@pytest.mark.parametrize(
    "event",
    [
        {
            "source": "aws.events",
            "detail-type": "Scheduled Event",
            "time": "2026-11-30T03:00:00Z",
        },
        {"scheduled_time": "2026-11-30T03:00:00Z"},
    ],
)
def test_schedule_event_submits_batch(monkeypatch, event):
    runs = []

    async def fake_submit(run_at):
        runs.append(run_at)
        return {"batch_id": "batch_1"}

    monkeypatch.setattr(main, "run_scheduled_collection", fake_submit)
    monkeypatch.setattr(main, "flush_logs", lambda: None)

    assert main.lambda_handler(event, CONTEXT) == {"batch_id": "batch_1"}
    assert runs == [datetime(2026, 11, 30, 12, 0, tzinfo=settings.TIMEZONE)]


def test_unknown_event_raises_and_flushes_logs(monkeypatch):
    flushed = []
    monkeypatch.setattr(main, "flush_logs", lambda: flushed.append(True))

    with pytest.raises(ValueError):
        main.lambda_handler({"foo": "bar"}, None)
    assert flushed == [True]


# ---------- 배치 결과 처리 비동기 호출 ----------


class FakeLambda:
    def __init__(self, status_code=202):
        self.status_code = status_code
        self.invocations = []

    def invoke(self, **kwargs):
        self.invocations.append(kwargs)
        return {"StatusCode": self.status_code}


def test_enqueue_invokes_self_asynchronously(monkeypatch):
    fake = FakeLambda()
    monkeypatch.setattr(batch_task, "_lambda_client", fake)

    batch_task.enqueue_batch_task(CONTEXT, "batch_1", "image", "evt_1")

    (call,) = fake.invocations
    assert call["FunctionName"] == FUNCTION_ARN
    assert call["InvocationType"] == "Event"
    assert json.loads(call["Payload"]) == {
        "task": "process_batch",
        "batch_id": "batch_1",
        "request_type": "image",
        "webhook_event_id": "evt_1",
    }


def test_enqueue_falls_back_to_function_name_env(monkeypatch):
    fake = FakeLambda()
    monkeypatch.setattr(batch_task, "_lambda_client", fake)
    monkeypatch.setenv("AWS_LAMBDA_FUNCTION_NAME", "giut-ai")

    batch_task.enqueue_batch_task(None, "batch_1", "text", None)

    assert fake.invocations[0]["FunctionName"] == "giut-ai"


def test_enqueue_raises_on_unexpected_status(monkeypatch):
    monkeypatch.setattr(batch_task, "_lambda_client", FakeLambda(status_code=500))
    with pytest.raises(RuntimeError):
        batch_task.enqueue_batch_task(CONTEXT, "batch_1", "text", None)


def test_batch_task_event_runs_processing(monkeypatch):
    calls = []

    async def fake_process(batch_id, request_type, lock_expires_at):
        calls.append((batch_id, request_type, lock_expires_at))
        return {"sent": 1}

    monkeypatch.setattr(batch_task, "process_completed_batch", fake_process)
    monkeypatch.setattr(main, "flush_logs", lambda: None)
    event = {"task": "process_batch", "batch_id": "batch_1", "request_type": "text"}
    # 실제 Lambda 컨텍스트처럼 남은 실행 시간을 알려 줌 (5분)
    lambda_context = SimpleNamespace(
        invoked_function_arn=FUNCTION_ARN, get_remaining_time_in_millis=lambda: 300_000
    )

    before = datetime.now(settings.TIMEZONE)
    assert main.lambda_handler(event, lambda_context) == {"sent": 1}
    after = datetime.now(settings.TIMEZONE)

    [(batch_id, request_type, lock_expires_at)] = calls
    assert (batch_id, request_type) == ("batch_1", "text")
    # 처리 잠금은 이 실행이 강제 종료되는 시각에 만료
    assert before + timedelta(minutes=5) <= lock_expires_at <= after + timedelta(minutes=5)


def test_batch_task_without_lambda_context_has_no_deadline(monkeypatch):
    calls = []

    async def fake_process(batch_id, request_type, lock_expires_at):
        calls.append(lock_expires_at)

    monkeypatch.setattr(batch_task, "process_completed_batch", fake_process)
    asyncio.run(
        batch_task.run_batch_task(
            {"task": "process_batch", "batch_id": "b", "request_type": "image"}, CONTEXT
        )
    )
    assert calls == [None]  # dispatcher가 Lambda 최대 제한시간 기준으로 정함


def test_batch_task_errors_propagate_for_lambda_retry(monkeypatch):
    async def boom(batch_id, request_type, lock_expires_at):
        raise RuntimeError("S3 down")

    monkeypatch.setattr(batch_task, "process_completed_batch", boom)
    monkeypatch.setattr(main, "flush_logs", lambda: None)

    with pytest.raises(RuntimeError):
        main.lambda_handler(
            {"task": "process_batch", "batch_id": "b", "request_type": "text"}, CONTEXT
        )
    with pytest.raises(ValueError):
        main.lambda_handler(
            {"task": "process_batch", "batch_id": "b", "request_type": "pdf"}, CONTEXT
        )


# ---------- 필수 환경변수 누락 ----------


@pytest.mark.parametrize("value", [None, "", "   ", ",", " , "])
def test_settings_require_lists_all_missing_names(monkeypatch, value):
    monkeypatch.setattr(settings, "COMPETITIONS_API_URL", value)
    monkeypatch.setattr(settings, "X_AI_API_KEY", None)

    with pytest.raises(
        MissingSettingsError, match="COMPETITIONS_API_URL, X_AI_API_KEY$"
    ):
        settings.require(*PIPELINE_REQUIRED_SETTINGS)


@pytest.mark.parametrize(
    "value, expected",
    [
        ("https://a.test", ["https://a.test"]),
        ("https://a.test,https://b.test", ["https://a.test", "https://b.test"]),
        # 공백, 빈 항목, 중복 주소는 제거
        (" https://a.test , ,https://b.test,https://a.test,", ["https://a.test", "https://b.test"]),
    ],
)
def test_competitions_api_urls_are_split_by_comma(monkeypatch, value, expected):
    monkeypatch.setattr(settings, "COMPETITIONS_API_URL", value)
    assert settings.competitions_api_urls == expected


@pytest.mark.parametrize("value", [None, "", " , "])
def test_competitions_api_urls_requires_an_address(monkeypatch, value):
    """주소 없이 전송한 것으로 처리되지 않도록 예외 발생"""
    monkeypatch.setattr(settings, "COMPETITIONS_API_URL", value)
    with pytest.raises(MissingSettingsError, match="COMPETITIONS_API_URL"):
        settings.competitions_api_urls


@pytest.mark.parametrize(
    "name, value", [("BATCH_CONTEXT_S3_BUCKET", None), ("COMPETITIONS_API_URL", " , ")]
)
def test_schedule_event_fails_before_collecting_without_settings(
    monkeypatch, name, value
):
    """배치를 제출한 뒤 결과 처리에서 실패하지 않도록 수집 전에 중단"""
    runs = []

    async def fake_submit(run_at):
        runs.append(run_at)

    monkeypatch.setattr(main, "run_scheduled_collection", fake_submit)
    monkeypatch.setattr(main, "flush_logs", lambda: None)
    monkeypatch.setattr(settings, name, value)

    with pytest.raises(MissingSettingsError, match=name):
        main.lambda_handler({"scheduled_time": "2026-11-30T03:00:00Z"}, CONTEXT)
    assert runs == []


def test_batch_task_fails_before_processing_without_settings(monkeypatch):
    """예외 전파 → Lambda 비동기 재시도 (설정을 고치면 재시도에서 처리됨)"""
    calls = []

    async def fake_process(batch_id, request_type, lock_expires_at):
        calls.append(batch_id)

    monkeypatch.setattr(batch_task, "process_completed_batch", fake_process)
    monkeypatch.setattr(main, "flush_logs", lambda: None)
    monkeypatch.setattr(settings, "X_AI_API_KEY", "")

    with pytest.raises(MissingSettingsError, match="X_AI_API_KEY"):
        main.lambda_handler(
            {"task": "process_batch", "batch_id": "b", "request_type": "text"}, CONTEXT
        )
    assert calls == []


def test_webhook_returns_500_without_settings(processed, monkeypatch):
    """처리를 넘기지 않고 500 → 설정을 고친 뒤 OpenAI 웹훅 재전송으로 처리"""
    monkeypatch.setattr(settings, "COMPETITIONS_API_URL", None)
    body = batch_body()

    response = main.lambda_handler(
        http_v2_event("/webhook/openai/text", body, signed_headers(body, TEXT_SECRET)),
        CONTEXT,
    )

    assert response["statusCode"] == 500
    assert json.loads(response["body"])["error"] == "settings not configured"
    assert processed == []

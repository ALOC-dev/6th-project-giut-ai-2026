import base64
from datetime import datetime
import hashlib
import hmac
import json
import time

from openai import AsyncOpenAI
import pytest

from api import webhook
from config.settings import settings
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


@pytest.fixture
def processed(monkeypatch):
    calls = []

    async def fake_process(batch_id, request_type):
        calls.append((batch_id, request_type))
        return {"sent": 1}

    monkeypatch.setattr(openai_client, "client", AsyncOpenAI(api_key="test"))
    monkeypatch.setattr(webhook, "process_completed_batch", fake_process)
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
        http_v2_event(path, body, signed_headers(body, secret)), None
    )

    assert response["statusCode"] == 200
    assert json.loads(response["body"])["result"] == {"sent": 1}
    assert processed == [("batch_1", request_type)]


def test_webhook_rest_api_base64_body(processed):
    body = batch_body()
    event = rest_v1_event(
        "/webhook/openai/text", body, signed_headers(body, TEXT_SECRET, lower=False)
    )

    assert main.lambda_handler(event, None)["statusCode"] == 200
    assert processed == [("batch_1", "text")]


def test_webhook_rejects_other_endpoint_secret(processed):
    body = batch_body()
    # 이미지 엔드포인트 시크릿으로 서명된 요청이 /text로 온 경우
    event = http_v2_event(
        "/webhook/openai/text", body, signed_headers(body, IMAGE_SECRET)
    )

    assert main.lambda_handler(event, None)["statusCode"] == 401
    assert processed == []


def test_webhook_rejects_missing_signature(processed):
    event = http_v2_event("/webhook/openai/text", batch_body(), {})

    assert main.lambda_handler(event, None)["statusCode"] == 401
    assert processed == []


@pytest.mark.parametrize(
    "path, method, status",
    [("/webhook/openai/unknown", "POST", 404), ("/webhook/openai/text", "GET", 405)],
)
def test_webhook_bad_route(processed, path, method, status):
    event = http_v2_event(path, "", {}, method=method)

    assert main.lambda_handler(event, None)["statusCode"] == status


def test_webhook_ignores_non_batch_event(processed):
    body = batch_body(event_type="response.completed")
    event = http_v2_event(
        "/webhook/openai/text", body, signed_headers(body, TEXT_SECRET)
    )

    assert main.lambda_handler(event, None)["statusCode"] == 200
    assert processed == []


def test_webhook_processing_error_returns_500(processed, monkeypatch):
    async def boom(batch_id, request_type):
        raise RuntimeError("S3 down")

    monkeypatch.setattr(webhook, "process_completed_batch", boom)
    body = batch_body()
    event = http_v2_event(
        "/webhook/openai/text", body, signed_headers(body, TEXT_SECRET)
    )

    # 500을 반환해야 OpenAI가 웹훅을 재전송함
    assert main.lambda_handler(event, None)["statusCode"] == 500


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

    monkeypatch.setattr(main, "submit_extraction_batch", fake_submit)
    monkeypatch.setattr(main, "flush_logs", lambda: None)

    assert main.lambda_handler(event, None) == {"batch_id": "batch_1"}
    assert runs == [datetime(2026, 11, 30, 12, 0, tzinfo=settings.TIMEZONE)]


def test_unknown_event_raises_and_flushes_logs(monkeypatch):
    flushed = []
    monkeypatch.setattr(main, "flush_logs", lambda: flushed.append(True))

    with pytest.raises(ValueError):
        main.lambda_handler({"foo": "bar"}, None)
    assert flushed == [True]

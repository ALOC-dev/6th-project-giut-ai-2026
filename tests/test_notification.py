import json
from types import SimpleNamespace

from openai.types import CompletionUsage
import pytest
import requests

from api import batch_task
from config.settings import settings
import main
from services import backend_client, notification
from storage import log_store

SUCCESS_TOPIC = "arn:aws:sns:ap-northeast-2:123:giut-success"
FAILURE_TOPIC = "arn:aws:sns:ap-northeast-2:123:giut-failure"
FUNCTION_ARN = "arn:aws:lambda:ap-northeast-2:123:function:giut-ai"
CONTEXT = SimpleNamespace(
    aws_request_id="req-1", invoked_function_arn=FUNCTION_ARN, function_version="$LATEST"
)
EVENT = {"task": "process_batch", "batch_id": "batch_1", "request_type": "text"}
RESPONSE = {"status_code": 201, "body": {"message": "등록됨", "ids": [1, 2]}}


class FakeSns:
    def __init__(self):
        self.published = []
        self.error = None

    def publish(self, **kwargs):
        if self.error:
            raise self.error
        # 실제 SNS처럼 크기 제한을 넘는 메시지는 거부
        if len(kwargs["Message"].encode()) > notification.SNS_MAX_MESSAGE_BYTES:
            raise ValueError("InvalidParameter: Message too long")
        self.published.append(kwargs)


class FakeS3:
    def __init__(self):
        self.keys = []

    def put_object(self, **kwargs):
        self.keys.append(kwargs["Key"])


@pytest.fixture
def sns(monkeypatch):
    fake = FakeSns()
    monkeypatch.setattr(notification, "_sns_client", fake)
    monkeypatch.setattr(settings, "SNS_ON_SUCCESS_ARN", SUCCESS_TOPIC)
    monkeypatch.setattr(settings, "SNS_ON_FAILURE_ARN", FAILURE_TOPIC)
    return fake


@pytest.fixture
def s3(monkeypatch):
    fake = FakeS3()
    monkeypatch.setattr(log_store, "s3_client", fake)
    monkeypatch.setattr(settings, "LOG_S3_BUCKET", "log-bucket")
    monkeypatch.setattr(log_store, "_buffers", {log_store.GPT_USAGE_LOG: []})
    monkeypatch.setattr(log_store, "_saved_uris", [])
    return fake


def _process_returning(monkeypatch, result):
    """백엔드 요청·GPT 사용량 로그를 남기고 result를 반환(예외면 발생)하는 배치 처리로 대체"""

    async def fake_process(batch_id, request_type, lock_expires_at):
        now = main.datetime.now(settings.TIMEZONE)
        log_store.write_backend_request_log(
            [], url="https://backend", sent_at=now, response=None, error=None
        )
        log_store.write_gpt_usage_log(
            CompletionUsage(prompt_tokens=1, completion_tokens=1, total_tokens=2),
            source_url=None,
            request_type="text",
        )
        if isinstance(result, Exception):
            raise result
        return result

    monkeypatch.setattr(batch_task, "process_completed_batch", fake_process)


def _message_json(message: str) -> dict:
    return json.loads(message)


def test_handler_publishes_response_with_log_files(sns, s3, monkeypatch):
    result = {"total": 3, "backend_response": RESPONSE, "context_s3_key": "ctx.json"}
    _process_returning(monkeypatch, result)
    log_store._saved_uris.append("s3://log-bucket/previous-run.json")

    assert main.lambda_handler(EVENT, None) == result

    (call,) = sns.published
    assert call["TopicArn"] == SUCCESS_TOPIC
    assert call["Subject"] == "[giut-ai] Success: backend response 201"
    # 핸들러 끝에서 저장되는 GPT 사용량 로그까지 포함하고, 이전 실행의 로그는 제외
    backend_key, usage_key = s3.keys
    assert "/backend_requests/" in backend_key and "/gpt_usage/" in usage_key
    assert call["Message"] == (
        "{\n"
        '\t"status_code": 201,\n'
        '\t"body": {\n'
        '\t\t"message": "등록됨",\n'
        '\t\t"ids": [\n\t\t\t1,\n\t\t\t2\n\t\t]\n'
        "\t},\n"
        '\t"log_files": [\n'
        f'\t\t"s3://log-bucket/{backend_key}",\n'
        f'\t\t"s3://log-bucket/{usage_key}"\n'
        "\t]\n"
        "}"
    )


def test_publish_failure_does_not_fail_handler(sns, s3, monkeypatch):
    """예외를 전파하면 이미 끝난 배치를 Lambda가 재시도함"""
    _process_returning(monkeypatch, {"backend_response": RESPONSE})
    sns.error = RuntimeError("sns down")

    assert main.lambda_handler(EVENT, None) == {"backend_response": RESPONSE}


@pytest.mark.parametrize(
    "result",
    [
        None,
        {"skipped": "already_processed"},
        {"backend_response": None},
        {"batch_id": "batch_1", "processed": None},
        {"statusCode": 200, "body": "{}"},
    ],
)
def test_no_notification_without_backend_response(sns, result):
    notification.notify_result(result, [])
    assert sns.published == []


def test_notifies_response_processed_during_collection(sns):
    notification.notify_result({"processed": {"backend_response": RESPONSE}}, [])
    assert [call["TopicArn"] for call in sns.published] == [SUCCESS_TOPIC]


def test_missing_topic_skips_publish(sns, monkeypatch):
    monkeypatch.setattr(settings, "SNS_ON_SUCCESS_ARN", None)
    monkeypatch.setattr(settings, "SNS_ON_FAILURE_ARN", None)
    notification.notify_result({"backend_response": RESPONSE}, [])
    notification.notify_error(RuntimeError("x"), EVENT, None, [])
    assert sns.published == []


def test_falls_back_to_compact_body_over_sns_limit():
    body = [1] * 49_000
    response = {"status_code": 201, "body": body}
    message = notification.format_response(response, [])

    assert len(message.encode()) <= notification.SNS_MAX_MESSAGE_BYTES
    assert _message_json(message) == {**response, "log_files": []}


# ---------- 실패 알림 ----------


def _backend_reply(monkeypatch, status_code: int, content: bytes):
    response = requests.Response()
    response.status_code = status_code
    response._content = content
    monkeypatch.setattr(backend_client, "_send", lambda *args: response)


def test_rejected_response_goes_to_failure_topic(sns, s3, monkeypatch):
    """백엔드 4xx 거부는 정상 반환되지만 실패로 알림"""
    rejected = {"status_code": 422, "body": {"message": "잘못된 요청"}}
    result = {"backend_response": rejected, "context_s3_key": "ctx.json"}
    _process_returning(monkeypatch, result)

    assert main.lambda_handler(EVENT, CONTEXT) == result

    (call,) = sns.published
    assert call["TopicArn"] == FAILURE_TOPIC
    assert call["Subject"] == "[giut-ai] Failure: backend response 422"
    assert _message_json(call["Message"]) == {
        **rejected,
        "log_files": [f"s3://log-bucket/{key}" for key in s3.keys],
    }


@pytest.mark.parametrize("status_code", [401, 429, 500, 503])
def test_raised_backend_error_includes_response(sns, s3, monkeypatch, status_code):
    """재시도 대상인 백엔드 오류는 예외를 전파하면서 응답 본문을 알림에 포함"""
    _backend_reply(monkeypatch, status_code, '{"message": "오류"}'.encode())
    with pytest.raises(requests.HTTPError) as raised:
        backend_client.post_competitions([], "key", max_attempts=1)
    _process_returning(monkeypatch, raised.value)

    with pytest.raises(notification.NotifiedError, match="BackendResponseError"):
        main.lambda_handler(EVENT, CONTEXT)

    (call,) = sns.published
    assert call["TopicArn"] == FAILURE_TOPIC
    assert call["Subject"] == f"[giut-ai] Failure: backend response {status_code}"
    assert _message_json(call["Message"]) == {
        "status_code": status_code,
        "body": {"message": "오류"},
        "log_files": [f"s3://log-bucket/{key}" for key in s3.keys],
    }


def test_other_error_is_notified_without_response(sns, s3, monkeypatch):
    # 다른 사이트의 HTTP 오류는 백엔드 응답으로 표시하지 않음
    response = requests.Response()
    response.status_code = 503
    _process_returning(monkeypatch, requests.HTTPError("site down", response=response))

    # on-failure destination 메일이 걸러지도록 NotifiedError로 전파 (Lambda 재시도는 유지)
    with pytest.raises(notification.NotifiedError, match="HTTPError: site down") as raised:
        main.lambda_handler(EVENT, CONTEXT)
    assert isinstance(raised.value.__cause__, requests.HTTPError)

    (call,) = sns.published
    assert call["TopicArn"] == FAILURE_TOPIC
    assert call["Subject"] == "[giut-ai] Failure: HTTPError"
    # Lambda on-failure destination 메시지와 같은 구조
    record = _message_json(call["Message"])
    assert record.pop("timestamp").endswith("Z")
    stack_trace = record["responsePayload"].pop("stackTrace")
    assert "raise result" in stack_trace[-1]
    assert record == {
        "version": "1.0",
        "requestContext": {"requestId": "req-1", "functionArn": FUNCTION_ARN},
        "requestPayload": EVENT,
        "responseContext": {
            "statusCode": 200,
            "executedVersion": "$LATEST",
            "functionError": "Unhandled",
        },
        "responsePayload": {
            "errorMessage": "site down",
            "errorType": "HTTPError",
            "requestId": "req-1",
        },
        "log_files": [f"s3://log-bucket/{key}" for key in s3.keys],
    }


def test_failure_publish_error_keeps_original_exception(sns, s3, monkeypatch):
    _process_returning(monkeypatch, RuntimeError("s3 down"))
    sns.error = ValueError("sns down")

    # 알리지 못했으므로 원래 예외를 전파해 on-failure destination 메일이 오게 함
    with pytest.raises(RuntimeError, match="^s3 down$") as raised:
        main.lambda_handler(EVENT, CONTEXT)
    assert type(raised.value) is RuntimeError


def test_webhook_exception_is_not_notified(sns, s3, monkeypatch):
    """이벤트에 서명 헤더가 들어 있고 OpenAI가 재전송하므로 알리지 않음"""

    async def boom(event, lambda_context):
        raise RuntimeError("bug")

    monkeypatch.setattr(main, "handle_webhook", boom)
    with pytest.raises(RuntimeError, match="bug"):
        main.lambda_handler(
            {"requestContext": {}, "httpMethod": "POST", "path": "/", "headers": {}},
            CONTEXT,
        )
    assert sns.published == []


def test_long_exception_name_is_cut_to_subject_limit(sns):
    long_error = type("E" * 200, (Exception,), {})

    assert notification.notify_error(long_error("x"), EVENT, CONTEXT, []) is True

    (call,) = sns.published
    assert len(call["Subject"]) == notification.MAX_SUBJECT_CHARS < 100
    assert call["Subject"].startswith("[giut-ai] Failure: EEE")
    # 제목만 자르고 본문에는 전체 이름을 담음
    assert _message_json(call["Message"])["responsePayload"]["errorType"] == "E" * 200


def test_error_event_over_sns_limit_when_indented_uses_compact_json(sns):
    event = {**EVENT, "items": [1] * 60_000}

    assert notification.notify_error(RuntimeError("x"), event, CONTEXT, []) is True

    (call,) = sns.published
    assert "\n" not in call["Message"]
    assert _message_json(call["Message"])["requestPayload"] == event


def test_error_event_over_sns_limit_even_if_compact_keeps_original_exception(
    sns, s3, monkeypatch
):
    """한 줄 JSON도 제한을 넘으면 발행이 거부되므로, 원래 예외를 전파해 destination 메일에 맡김"""
    _process_returning(monkeypatch, RuntimeError("s3 down"))
    event = {**EVENT, "padding": "x" * notification.SNS_MAX_MESSAGE_BYTES}

    with pytest.raises(RuntimeError, match="^s3 down$") as raised:
        main.lambda_handler(event, CONTEXT)

    assert type(raised.value) is RuntimeError
    assert sns.published == []


# ---------- 정기 수집 이벤트 ----------

SCHEDULE_EVENT = {"source": "aws.scheduler", "time": "2026-12-28T03:00:00Z"}


def _collection_returning(monkeypatch, result):
    async def fake_collection(run_at):
        if isinstance(result, Exception):
            raise result
        return result

    monkeypatch.setattr(main, "run_scheduled_collection", fake_collection)


@pytest.mark.parametrize(
    "backend_response, topic, subject",
    [
        (RESPONSE, SUCCESS_TOPIC, "[giut-ai] Success: backend response 201"),
        (
            {"status_code": 422, "body": {"message": "잘못된 요청"}},
            FAILURE_TOPIC,
            "[giut-ai] Failure: backend response 422",
        ),
    ],
)
def test_schedule_notifies_response_processed_immediately(
    sns, s3, monkeypatch, backend_response, topic, subject
):
    """텍스트 요청이 없어 수집에서 바로 백엔드로 전송한 경우"""
    result = {"batch_id": None, "processed": {"backend_response": backend_response}}
    _collection_returning(monkeypatch, result)

    assert main.lambda_handler(SCHEDULE_EVENT, CONTEXT) == result

    (call,) = sns.published
    assert (call["TopicArn"], call["Subject"]) == (topic, subject)
    assert _message_json(call["Message"]) == {**backend_response, "log_files": []}


def test_schedule_submitting_batch_is_not_notified(sns, s3, monkeypatch):
    """배치 제출만 한 실행은 아직 백엔드 응답이 없으므로 알리지 않음"""
    _collection_returning(monkeypatch, {"batch_id": "batch_1", "processed": None})

    main.lambda_handler(SCHEDULE_EVENT, CONTEXT)

    assert sns.published == []


def test_schedule_failure_is_notified(sns, s3, monkeypatch):
    _collection_returning(monkeypatch, RuntimeError("openai down"))

    with pytest.raises(notification.NotifiedError, match="RuntimeError: openai down"):
        main.lambda_handler(SCHEDULE_EVENT, CONTEXT)

    (call,) = sns.published
    assert call["TopicArn"] == FAILURE_TOPIC
    assert call["Subject"] == "[giut-ai] Failure: RuntimeError"
    record = _message_json(call["Message"])
    assert record["requestPayload"] == SCHEDULE_EVENT
    assert record["responsePayload"]["errorMessage"] == "openai down"


# ---------- 저장된 로그 위치 ----------


def test_take_saved_log_uris_returns_saved_logs_once(s3):
    assert log_store.take_saved_log_uris() == []

    log_store._put_log("logs/a.json", "{}", "application/json")
    log_store._put_log("logs/b.jsonl", "{}", "application/x-ndjson")

    uris = log_store.take_saved_log_uris()
    assert uris == ["s3://log-bucket/logs/a.json", "s3://log-bucket/logs/b.jsonl"]
    assert log_store.take_saved_log_uris() == []
    # 이미 꺼낸 목록은 이후 저장의 영향을 받지 않음
    log_store._put_log("logs/c.json", "{}", "application/json")
    assert len(uris) == 2
    assert log_store.take_saved_log_uris() == ["s3://log-bucket/logs/c.json"]


def test_failed_log_upload_is_not_in_saved_uris(s3, monkeypatch):
    def fail(**kwargs):
        raise RuntimeError("s3 down")

    monkeypatch.setattr(s3, "put_object", fail)
    with pytest.raises(RuntimeError, match="s3 down"):
        log_store._put_log("logs/a.json", "{}", "application/json")
    assert log_store.take_saved_log_uris() == []

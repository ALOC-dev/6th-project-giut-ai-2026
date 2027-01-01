import io
import json
from types import SimpleNamespace

from botocore.exceptions import ClientError
from openai.types import CompletionUsage
import pytest
import requests

from api import batch_task
from config.settings import settings
import main
from services import backend_client, notification
from storage import batch_context, failed_attempts, log_store, pending_results
from storage.failed_attempts import record_failed_attempt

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
    # 기본은 마지막 시도로 둠 (횟수 기록은 attempt_store를 쓰는 테스트에서 검증)
    monkeypatch.setattr(
        notification,
        "record_failed_attempt",
        lambda request_id: notification.MAX_INVOKE_ATTEMPTS,
    )
    return fake


class FakeAttemptStore:
    """실패 횟수를 저장하는 S3 (객체 키 → 내용)"""

    def __init__(self):
        self.objects = {}

    def get_object(self, Bucket, Key):
        if Key not in self.objects:
            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        return {"Body": io.BytesIO(self.objects[Key])}

    def put_object(self, Bucket, Key, Body, **kwargs):
        self.objects[Key] = Body

    def delete_object(self, Bucket, Key):
        self.objects.pop(Key, None)


@pytest.fixture(autouse=True)
def fake_attempt_s3(monkeypatch):
    """실패 횟수와 보관한 처리 결과가 실제 S3로 가지 않도록 모든 테스트에서 대체"""
    fake = FakeAttemptStore()
    monkeypatch.setattr(batch_context, "_s3", fake)
    monkeypatch.setattr(failed_attempts, "_s3", fake)
    monkeypatch.setattr(pending_results, "_s3", fake)
    return fake


@pytest.fixture
def attempt_store(sns, fake_attempt_s3, monkeypatch):
    monkeypatch.setattr(notification, "record_failed_attempt", record_failed_attempt)
    return fake_attempt_s3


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
    result = {"total": 4, "sent": 2, "rejected": 0, "failed": 1, "backend_response": RESPONSE}
    _process_returning(monkeypatch, result)
    log_store._saved_uris.append("s3://log-bucket/previous-run.json")

    assert main.lambda_handler(EVENT, None) == result

    (call,) = sns.published
    assert call["TopicArn"] == SUCCESS_TOPIC
    assert call["Subject"] == "[giut-ai] Success: backend response (success 2, failed 1)"
    # 핸들러 끝에서 저장되는 GPT 사용량 로그까지 포함하고, 이전 실행의 로그는 제외
    backend_key, usage_key = s3.keys
    assert "/backend_requests/" in backend_key and "/gpt_usage/" in usage_key
    assert call["Message"] == (
        "{\n"
        '\t"text_status_code": 201,\n'
        '\t"image_status_code": "전송 없음",\n'
        '\t"success_count": 2,\n'
        '\t"failed_count": 1,\n'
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
    assert not notification.notify_error(RuntimeError("x"), EVENT, CONTEXT, [])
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
    result = {"sent": 0, "rejected": 2, "failed": 1, "backend_response": rejected}
    _process_returning(monkeypatch, result)

    assert main.lambda_handler(EVENT, CONTEXT) == result

    (call,) = sns.published
    assert call["TopicArn"] == FAILURE_TOPIC
    # 백엔드가 거부한 2건 + 처리하지 못한 1건
    assert call["Subject"] == "[giut-ai] Failure: backend response 422 (success 0, failed 3)"
    assert _message_json(call["Message"]) == {
        "success_count": 0,
        "failed_count": 3,
        **rejected,
        "log_files": [f"s3://log-bucket/{key}" for key in s3.keys],
    }


@pytest.mark.parametrize("status_code", [401, 429, 500, 503])
def test_raised_backend_error_includes_response(sns, s3, monkeypatch, status_code):
    """재시도 대상인 백엔드 오류는 예외를 전파하면서 응답 본문을 알림에 포함"""
    _backend_reply(monkeypatch, status_code, '{"message": "오류"}'.encode())
    with pytest.raises(requests.HTTPError) as raised:
        backend_client.post_competitions([], "key", "https://backend.test", max_attempts=1)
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


@pytest.mark.parametrize(
    "make_error, outcome",
    [
        (lambda: _backend_error(503), 503),
        # 응답이 없는 실패
        (lambda: requests.ConnectionError("down"), "실패 (ConnectionError)"),
    ],
)
def test_raised_backend_error_includes_result_of_each_server(
    sns, s3, monkeypatch, make_error, outcome
):
    """여러 백엔드 중 어느 곳이 실패했는지 알림에서 확인할 수 있어야 함"""
    servers = {"https://a.test": 201, "https://b.test": outcome}
    error = make_error()
    error.backend_servers = servers
    _process_returning(monkeypatch, error)

    with pytest.raises(notification.NotifiedError):
        main.lambda_handler(EVENT, CONTEXT)

    (call,) = sns.published
    assert _message_json(call["Message"])["servers"] == servers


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
        "requestContext": {
            "requestId": "req-1",
            "functionArn": FUNCTION_ARN,
            "condition": "RetriesExhausted",
            "approximateInvokeCount": 3,
        },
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


# ---------- 마지막 시도에서만 실패 알림 ----------


def _context(request_id: str) -> SimpleNamespace:
    return SimpleNamespace(**{**vars(CONTEXT), "aws_request_id": request_id})


def test_only_last_attempt_is_notified(sns, s3, attempt_store, monkeypatch):
    _process_returning(monkeypatch, RuntimeError("s3 down"))

    for _ in range(2):
        # 앞선 시도는 알리지 않고 원래 예외를 전파해 재시도
        with pytest.raises(RuntimeError, match="^s3 down$") as raised:
            main.lambda_handler(EVENT, _context("req-a"))
        assert type(raised.value) is RuntimeError
    # 다른 요청의 실패는 따로 셈
    with pytest.raises(RuntimeError, match="^s3 down$"):
        main.lambda_handler(EVENT, _context("req-b"))
    assert sns.published == []

    with pytest.raises(notification.NotifiedError):
        main.lambda_handler(EVENT, _context("req-a"))
    (call,) = sns.published
    assert _message_json(call["Message"])["requestContext"]["requestId"] == "req-a"
    # 재시도가 끝난 req-a의 횟수만 삭제
    assert [key.split("/")[-1] for key in attempt_store.objects] == ["req-b.json"]


def test_recovered_retry_sends_only_success(sns, s3, attempt_store, monkeypatch):
    _process_returning(monkeypatch, RuntimeError("temporary"))
    with pytest.raises(RuntimeError, match="^temporary$"):
        main.lambda_handler(EVENT, CONTEXT)
    assert len(attempt_store.objects) == 1

    _process_returning(monkeypatch, {"backend_response": RESPONSE})
    main.lambda_handler(EVENT, CONTEXT)

    assert [call["TopicArn"] for call in sns.published] == [SUCCESS_TOPIC]
    assert attempt_store.objects == {}


def test_attempts_are_cleared_even_if_result_notification_fails(
    sns, s3, attempt_store, monkeypatch
):
    """처리에 성공했으면 알림이 예외로 끝나도 이전 실패 횟수가 남지 않음"""
    _process_returning(monkeypatch, RuntimeError("temporary"))
    with pytest.raises(RuntimeError, match="^temporary$"):
        main.lambda_handler(EVENT, CONTEXT)
    assert len(attempt_store.objects) == 1

    def boom(result, log_uris):
        raise RuntimeError("notify failed")

    monkeypatch.setattr(main, "notify_result", boom)
    _process_returning(monkeypatch, {"backend_response": RESPONSE})
    with pytest.raises(RuntimeError, match="^notify failed$"):
        main.lambda_handler(EVENT, CONTEXT)
    assert attempt_store.objects == {}


def test_attempts_are_cleared_when_success_publish_fails(
    sns, s3, attempt_store, monkeypatch
):
    _process_returning(monkeypatch, RuntimeError("temporary"))
    with pytest.raises(RuntimeError, match="^temporary$"):
        main.lambda_handler(EVENT, CONTEXT)

    sns.error = ValueError("sns down")
    _process_returning(monkeypatch, {"backend_response": RESPONSE})
    assert main.lambda_handler(EVENT, CONTEXT) == {"backend_response": RESPONSE}
    assert attempt_store.objects == {}


def test_attempt_cleanup_failure_is_ignored(sns, s3, attempt_store, monkeypatch):
    """이미 끝난 처리를 재시도하거나 마지막 알림을 막지 않음"""

    def denied(**kwargs):
        raise ClientError({"Error": {"Code": "AccessDenied"}}, "DeleteObject")

    monkeypatch.setattr(attempt_store, "delete_object", denied)
    _process_returning(monkeypatch, {"backend_response": RESPONSE})
    assert main.lambda_handler(EVENT, CONTEXT) == {"backend_response": RESPONSE}

    _process_returning(monkeypatch, RuntimeError("s3 down"))
    for _ in range(2):
        with pytest.raises(RuntimeError, match="^s3 down$"):
            main.lambda_handler(EVENT, CONTEXT)
    with pytest.raises(notification.NotifiedError):
        main.lambda_handler(EVENT, CONTEXT)
    assert [call["TopicArn"] for call in sns.published] == [SUCCESS_TOPIC, FAILURE_TOPIC]


def test_attempt_count_failure_keeps_original_exception(
    sns, s3, attempt_store, monkeypatch
):
    """횟수를 셀 수 없으면 원래 예외를 전파해 on-failure destination 메일에 맡김"""

    def denied(**kwargs):
        raise ClientError({"Error": {"Code": "AccessDenied"}}, "GetObject")

    monkeypatch.setattr(attempt_store, "get_object", denied)
    _process_returning(monkeypatch, RuntimeError("s3 down"))

    for _ in range(3):
        with pytest.raises(RuntimeError, match="^s3 down$"):
            main.lambda_handler(EVENT, CONTEXT)
    assert sns.published == []


def test_missing_request_id_is_not_notified(sns):
    assert notification.notify_error(RuntimeError("x"), EVENT, None, []) is False
    assert sns.published == []


def test_record_failed_attempt_counts_per_request(attempt_store, monkeypatch):
    monkeypatch.setattr(settings, "BATCH_CONTEXT_S3_PREFIX", "ctx")

    assert [record_failed_attempt("req-a") for _ in range(3)] == [1, 2, 3]
    assert record_failed_attempt("req-b") == 1
    assert {key: json.loads(body) for key, body in attempt_store.objects.items()} == {
        "ctx/failed_attempts/req-a.json": {"count": 3},
        "ctx/failed_attempts/req-b.json": {"count": 1},
    }


def test_backend_error_is_notified_only_on_last_attempt(
    sns, s3, attempt_store, monkeypatch
):
    """백엔드 5xx도 재시도로 해결될 수 있으므로 마지막 시도의 응답만 알림"""
    _backend_reply(monkeypatch, 503, '{"message": "점검 중"}'.encode())
    with pytest.raises(requests.HTTPError) as error:
        backend_client.post_competitions([], "key", "https://backend.test", max_attempts=1)
    _process_returning(monkeypatch, error.value)

    for _ in range(2):
        with pytest.raises(backend_client.BackendResponseError):
            main.lambda_handler(EVENT, CONTEXT)
    assert sns.published == []

    with pytest.raises(notification.NotifiedError):
        main.lambda_handler(EVENT, CONTEXT)
    (call,) = sns.published
    assert call["Subject"] == "[giut-ai] Failure: backend response 503"
    assert _message_json(call["Message"])["body"] == {"message": "점검 중"}


def test_rejected_response_is_notified_without_counting(
    sns, s3, attempt_store, monkeypatch
):
    """백엔드 거부(422 등)는 재시도하지 않으므로 첫 실행에서 바로 알림"""
    rejected = {"status_code": 422, "body": {"message": "잘못된 요청"}}
    _process_returning(monkeypatch, {"backend_response": rejected})

    main.lambda_handler(EVENT, CONTEXT)

    assert [call["TopicArn"] for call in sns.published] == [FAILURE_TOPIC]
    assert attempt_store.objects == {}


def test_uncounted_attempt_leaves_final_failure_to_destination(
    sns, s3, attempt_store, monkeypatch
):
    """한 번이 제한시간 초과 등으로 강제 종료되어 기록되지 않으면, 마지막 시도도 원래 예외를 전파"""
    _process_returning(monkeypatch, RuntimeError("s3 down"))

    for _ in range(notification.MAX_INVOKE_ATTEMPTS - 1):
        with pytest.raises(RuntimeError, match="^s3 down$") as raised:
            main.lambda_handler(EVENT, CONTEXT)
        assert type(raised.value) is RuntimeError
    assert sns.published == []


def test_attempt_save_failure_keeps_original_exception(
    sns, s3, attempt_store, monkeypatch
):
    """읽기는 되지만 쓰기가 안 되는 경우도 원래 예외를 가리지 않음"""

    def denied(**kwargs):
        raise ClientError({"Error": {"Code": "AccessDenied"}}, "PutObject")

    monkeypatch.setattr(attempt_store, "put_object", denied)
    _process_returning(monkeypatch, RuntimeError("s3 down"))

    with pytest.raises(RuntimeError, match="^s3 down$"):
        main.lambda_handler(EVENT, CONTEXT)
    assert sns.published == []


def test_publish_failure_on_last_attempt_keeps_original_exception(
    sns, s3, attempt_store, monkeypatch
):
    _process_returning(monkeypatch, RuntimeError("s3 down"))
    sns.error = ValueError("sns down")

    for _ in range(notification.MAX_INVOKE_ATTEMPTS):
        with pytest.raises(RuntimeError, match="^s3 down$") as raised:
            main.lambda_handler(EVENT, CONTEXT)
        assert type(raised.value) is RuntimeError


def test_webhook_exception_is_not_counted(sns, s3, attempt_store, monkeypatch):
    """웹훅은 동기 호출이라 Lambda가 재시도하지 않음"""

    async def boom(event, lambda_context):
        raise RuntimeError("bug")

    monkeypatch.setattr(main, "handle_webhook", boom)
    with pytest.raises(RuntimeError, match="^bug$"):
        main.lambda_handler(
            {"requestContext": {}, "httpMethod": "POST", "path": "/", "headers": {}},
            CONTEXT,
        )
    assert attempt_store.objects == {}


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
        (RESPONSE, SUCCESS_TOPIC, "[giut-ai] Success: backend response (success 1, failed 0)"),
        (
            {"status_code": 422, "body": {"message": "잘못된 요청"}},
            FAILURE_TOPIC,
            "[giut-ai] Failure: backend response 422 (success 0, failed 1)",
        ),
    ],
)
def test_schedule_notifies_response_processed_immediately(
    sns, s3, monkeypatch, backend_response, topic, subject
):
    """텍스트 요청이 없어 수집에서 바로 백엔드로 전송한 경우"""
    rejected = int(topic == FAILURE_TOPIC)
    processed = {
        "sent": 1 - rejected,
        "rejected": rejected,
        "failed": 0,
        "backend_response": backend_response,
    }
    result = {"batch_id": None, "processed": processed}
    _collection_returning(monkeypatch, result)

    assert main.lambda_handler(SCHEDULE_EVENT, CONTEXT) == result

    (call,) = sns.published
    assert (call["TopicArn"], call["Subject"]) == (topic, subject)
    message = _message_json(call["Message"])
    assert message["body"] == backend_response["body"]
    assert (message["success_count"], message["failed_count"]) == (1 - rejected, rejected)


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


def test_schedule_failure_is_notified_only_on_last_attempt(
    sns, s3, attempt_store, monkeypatch
):
    _collection_returning(monkeypatch, RuntimeError("openai down"))

    for _ in range(2):
        with pytest.raises(RuntimeError, match="^openai down$"):
            main.lambda_handler(SCHEDULE_EVENT, CONTEXT)
    assert sns.published == []

    with pytest.raises(notification.NotifiedError):
        main.lambda_handler(SCHEDULE_EVENT, CONTEXT)
    assert [call["TopicArn"] for call in sns.published] == [FAILURE_TOPIC]


def _collected(collected: int, failures: list[str], batch_id=None) -> dict:
    return {
        "batch_id": batch_id,
        "collected": collected,
        "collect_failures": failures,
        "processed": None,
    }


def test_no_collected_pages_is_notified_as_success(sns, s3, monkeypatch):
    _collection_returning(monkeypatch, _collected(0, []))

    main.lambda_handler(SCHEDULE_EVENT, CONTEXT)

    (call,) = sns.published
    assert call["TopicArn"] == SUCCESS_TOPIC
    assert call["Subject"] == "[giut-ai] Success: no pages to send"
    assert _message_json(call["Message"]) == {
        "message": "새로 수집된 게시물이 없어 보낼 페이지가 없습니다.",
        "collected_count": 0,
        "log_files": [],
    }


@pytest.mark.parametrize("collected, batch_id", [(0, None), (3, "batch_1")])
def test_collection_failures_go_to_failure_topic(
    sns, s3, monkeypatch, collected, batch_id
):
    """수집에 실패해 0건인 경우를 '보낼 페이지 없음' 성공으로 알리지 않음"""
    failures = ["uos: RSS 파싱 실패", "x" * 1_000]
    _collection_returning(monkeypatch, _collected(collected, failures, batch_id))

    main.lambda_handler(SCHEDULE_EVENT, CONTEXT)

    (call,) = sns.published
    assert call["TopicArn"] == FAILURE_TOPIC
    assert call["Subject"] == "[giut-ai] Failure: collection (failed 2)"
    message = _message_json(call["Message"])
    assert message["failed_count"] == 2
    assert message["failures"] == [failures[0], "x" * notification.MAX_FAILURE_CHARS]


def test_collected_pages_without_failure_are_not_notified(sns, s3, monkeypatch):
    _collection_returning(monkeypatch, _collected(3, [], "batch_1"))
    main.lambda_handler(SCHEDULE_EVENT, CONTEXT)
    assert sns.published == []


# ---------- 처리하지 못한 게시물은 백엔드 응답과 별도로 알림 ----------

FAILURES = ["https://a (ValueError: bad)", "https://b (BatchResponseError: 응답 없음)"]


@pytest.mark.parametrize(
    "result, subject, text",
    [
        (
            {"sent": 0, "rejected": 0, "failed": 2, "backend_response": None},
            "[giut-ai] Failure: extraction (failed 2)",
            "처리하지 못한 게시물입니다",
        ),
        (
            {"abandoned": "batch_1", "status": "expired"},
            "[giut-ai] Failure: batch abandoned (failed 2)",
            "배치 batch_1, 상태 expired",
        ),
    ],
)
def test_failed_pages_without_backend_response(sns, s3, monkeypatch, result, subject, text):
    _process_returning(
        monkeypatch, {**result, "failures": FAILURES, "context_s3_key": "ctx.json"}
    )

    main.lambda_handler(EVENT, CONTEXT)

    (call,) = sns.published
    assert (call["TopicArn"], call["Subject"]) == (FAILURE_TOPIC, subject)
    message = _message_json(call["Message"])
    assert text in message.pop("message")
    assert message == {
        "failed_count": 2,
        "failures": FAILURES,
        "context_s3_key": "ctx.json",
        "log_files": [f"s3://log-bucket/{key}" for key in s3.keys],
    }


PARTIAL_RESULT = {
    "sent": 3,
    "rejected": 0,
    "failed": 2,
    "failures": FAILURES,
    "backend_response": RESPONSE,
}


def test_partial_failure_sends_success_and_failed_pages_separately(
    sns, s3, monkeypatch
):
    _process_returning(monkeypatch, PARTIAL_RESULT)

    main.lambda_handler(EVENT, CONTEXT)

    assert [(call["TopicArn"], call["Subject"]) for call in sns.published] == [
        (SUCCESS_TOPIC, "[giut-ai] Success: backend response (success 3, failed 2)"),
        (FAILURE_TOPIC, "[giut-ai] Failure: extraction (failed 2)"),
    ]
    success, failure = (_message_json(call["Message"]) for call in sns.published)
    assert success["body"] == RESPONSE["body"] and "failures" not in success
    assert failure["failures"] == FAILURES and "body" not in failure


def test_failed_pages_are_notified_even_if_response_publish_fails(sns, monkeypatch):
    publish = sns.publish

    def fail_success_topic(**kwargs):
        if kwargs["TopicArn"] == SUCCESS_TOPIC:
            raise RuntimeError("sns down")
        publish(**kwargs)

    monkeypatch.setattr(sns, "publish", fail_success_topic)
    notification.notify_result(PARTIAL_RESULT, [])
    assert [call["TopicArn"] for call in sns.published] == [FAILURE_TOPIC]


# ---------- 단계별 결과를 합쳐 한 번만 알림 ----------

TEXT_KEY = "ctx/20261230T0000.json"
IMAGE_KEY = "ctx/20261230T0000_image.json"
B64_KEY = "ctx/20261230T0000_image_b64.json"


def _stage_result(ids, *, failed=0, filtered=0, status_code=201, **keys) -> dict:
    """ids: 백엔드로 보낸 공모전 id (None이면 전송하지 않음)"""
    accepted = status_code < 400
    response = None
    if ids is not None:
        body = [{"id": i} for i in ids] if accepted else {"message": "거부"}
        response = {"status_code": status_code, "body": body}
    return {
        "sent": len(ids or []) if accepted else 0,
        "rejected": 0 if accepted else len(ids),
        "failed": failed,
        "filtered": filtered,
        "backend_response": response,
        **keys,
    }


def _text_result(ids, has_image=True, **kwargs) -> dict:
    image_key = IMAGE_KEY if has_image else None
    return _stage_result(
        ids, context_s3_key=TEXT_KEY, image_context_s3_key=image_key, **kwargs
    )


def _image_result(ids, has_base64=False, **kwargs) -> dict:
    return _stage_result(
        ids,
        context_s3_key=IMAGE_KEY,
        text_context_key=TEXT_KEY,
        base64_context_s3_key=B64_KEY if has_base64 else None,
        **kwargs,
    )


def _base64_result(ids, **kwargs) -> dict:
    return _stage_result(
        ids,
        context_s3_key=B64_KEY,
        text_context_key=TEXT_KEY,
        base64_context_s3_key=None,
        **kwargs,
    )


def _sent_mails(sns) -> list[tuple[str, str]]:
    return [(call["TopicArn"], call["Subject"]) for call in sns.published]


def _status_codes(message: dict) -> dict:
    suffix = "_status_code"
    return {k.removesuffix(suffix): v for k, v in message.items() if k.endswith(suffix)}


def test_text_and_image_results_are_sent_in_one_mail(sns, fake_attempt_s3):
    notification.notify_result(_text_result([1, 2], failed=1), ["s3://text"])
    assert sns.published == []

    notification.notify_result(_image_result([3]), ["s3://image"])

    assert _sent_mails(sns) == [
        (SUCCESS_TOPIC, "[giut-ai] Success: backend response (success 3, failed 1)")
    ]
    assert _message_json(sns.published[0]["Message"]) == {
        "text_status_code": 201,
        "image_status_code": 201,
        "success_count": 3,
        "failed_count": 1,
        "body": [{"id": 1}, {"id": 2}, {"id": 3}],
        "log_files": ["s3://text", "s3://image"],
    }
    assert fake_attempt_s3.objects == {}


def test_base64_retry_result_is_included(sns, fake_attempt_s3):
    notification.notify_result(_text_result([1]), [])
    notification.notify_result(_image_result([2], has_base64=True), [])
    assert sns.published == []

    notification.notify_result(_base64_result([3]), [])

    (call,) = sns.published
    message = _message_json(call["Message"])
    assert message["body"] == [{"id": 1}, {"id": 2}, {"id": 3}]
    # base64 재시도 단계의 상태 코드는 실행된 경우에만 표시
    assert _status_codes(message) == {"text": 201, "image": 201, "image_base64": 201}
    assert fake_attempt_s3.objects == {}


def test_text_result_without_image_stage_is_sent_immediately(sns):
    notification.notify_result(_text_result([1], has_image=False), [])
    assert _sent_mails(sns) == [
        (SUCCESS_TOPIC, "[giut-ai] Success: backend response (success 1, failed 0)")
    ]


@pytest.mark.parametrize("text_ids, image_ids", [([1], None), (None, [1])])
def test_one_stage_without_response(sns, text_ids, image_ids):
    """한 단계에서 보낼 것이 없었어도 나머지 단계의 응답과 전체 건수를 알림"""
    notification.notify_result(_text_result(text_ids, failed=1), [])
    notification.notify_result(_image_result(image_ids, failed=1), [])

    (call,) = sns.published
    message = _message_json(call["Message"])
    assert message["body"] == [{"id": 1}]
    assert (message["success_count"], message["failed_count"]) == (1, 2)
    assert _status_codes(message) == {
        "text": 201 if text_ids else "전송 없음",
        "image": 201 if image_ids else "전송 없음",
    }


def test_all_filtered_without_image_stage_is_notified_as_success(sns):
    result = _text_result(None, has_image=False, filtered=2)
    notification.notify_result(result, ["s3://text"])

    assert _sent_mails(sns) == [
        (SUCCESS_TOPIC, "[giut-ai] Success: all pages filtered (filtered 2)")
    ]
    assert _message_json(sns.published[0]["Message"]) == {
        "message": "수집된 게시물이 모두 필터링되어 보낼 게시물이 없습니다.",
        "filtered_count": 2,
        "log_files": ["s3://text"],
    }


@pytest.mark.parametrize("text_filtered", [0, 2])
def test_all_filtered_is_notified_after_last_stage(sns, fake_attempt_s3, text_filtered):
    notification.notify_result(_text_result(None, filtered=text_filtered), ["s3://text"])
    assert sns.published == []

    notification.notify_result(_image_result(None, filtered=1), ["s3://image"])

    (call,) = sns.published
    message = _message_json(call["Message"])
    assert call["TopicArn"] == SUCCESS_TOPIC
    assert message["filtered_count"] == text_filtered + 1
    assert message["log_files"] == ["s3://text", "s3://image"]
    assert fake_attempt_s3.objects == {}


@pytest.mark.parametrize(
    "text",
    [
        {"ids": None, "failed": 1, "failures": ["https://a (ValueError: x)"]},
        {"ids": [1], "status_code": 422},
    ],
)
def test_filtered_with_failure_sends_only_failure(sns, fake_attempt_s3, text):
    """일부가 실패했으면 모두 필터링된 것이 아니므로 실패만 알림"""
    notification.notify_result(_text_result(**text, filtered=1), [])
    notification.notify_result(_image_result(None, filtered=1), [])
    assert [topic for topic, _ in _sent_mails(sns)] == [FAILURE_TOPIC]
    assert fake_attempt_s3.objects == {}


def test_pending_result_is_kept_if_all_filtered_publish_fails(sns):
    notification.notify_result(_text_result(None, filtered=1), [])
    sns.error = RuntimeError("sns down")
    notification.notify_result(_image_result(None, filtered=1), [])
    assert pending_results.load_pending_result(TEXT_KEY)["filtered_count"] == 1


def test_rejection_is_sent_immediately_and_counted_in_merged_mail(sns):
    notification.notify_result(_text_result([1, 2], status_code=422), [])
    assert _sent_mails(sns) == [
        (FAILURE_TOPIC, "[giut-ai] Failure: backend response 422 (success 0, failed 2)")
    ]

    notification.notify_result(_image_result([3]), [])
    assert _sent_mails(sns)[1:] == [
        (SUCCESS_TOPIC, "[giut-ai] Success: backend response (success 1, failed 2)")
    ]
    message = _message_json(sns.published[1]["Message"])
    assert message["body"] == [{"id": 3}]
    assert _status_codes(message) == {"text": 422, "image": 201}


def test_text_result_is_sent_if_image_stage_finished_first(sns):
    batch_context.save_batch_context(IMAGE_KEY, {"processed_at": "2026-12-30T01:00:00"})
    notification.notify_result(_text_result([1]), [])
    assert [topic for topic, _ in _sent_mails(sns)] == [SUCCESS_TOPIC]
    # 이미지 단계 결과는 이미 다른 메일로 알림
    message = _message_json(sns.published[0]["Message"])
    assert _status_codes(message) == {"text": 201, "image": "확인 안 됨"}


@pytest.mark.parametrize("operation", ["get_object", "put_object"])
def test_storage_failure_does_not_lose_mail(sns, fake_attempt_s3, monkeypatch, operation):
    """보관하거나 읽지 못하면 합치지 못하더라도 각 단계의 결과를 알림"""

    def denied(**kwargs):
        raise ClientError({"Error": {"Code": "AccessDenied"}}, operation)

    monkeypatch.setattr(fake_attempt_s3, operation, denied)
    notification.notify_result(_text_result([1]), [])
    notification.notify_result(_image_result([2]), [])
    assert [_message_json(call["Message"])["body"] for call in sns.published] == [
        [{"id": 1}],
        [{"id": 2}],
    ]


def test_merged_body_over_sns_limit_is_omitted(sns):
    text, image = _text_result([1]), _image_result([2])
    for result in (text, image):
        result["backend_response"]["body"] = [{"summary": "x" * 140_000}]
    notification.notify_result(text, ["s3://text"])
    notification.notify_result(image, ["s3://image"])

    (call,) = sns.published
    message = _message_json(call["Message"])
    assert message["body"].startswith("응답이 너무 커서 생략됨")
    assert message["success_count"] == 2
    assert message["log_files"] == ["s3://text", "s3://image"]


def test_handler_merges_log_files_of_each_run(sns, s3, monkeypatch):
    """단계마다 다른 Lambda 실행이 저장한 로그 위치도 합친 메일에 모두 담음"""
    for result in (_text_result([1]), _image_result([2])):
        _process_returning(monkeypatch, result)
        main.lambda_handler(EVENT, None)

    (call,) = sns.published
    assert len(s3.keys) == 4  # 실행마다 백엔드 요청 로그 + GPT 사용량 로그
    assert _message_json(call["Message"])["log_files"] == [
        f"s3://log-bucket/{key}" for key in s3.keys
    ]


def test_failed_pages_are_sent_without_waiting_for_image_stage(sns):
    """추출 실패는 바로 알리고, 전송 결과는 마지막 단계까지 보관"""
    text = _text_result([1], failed=1, failures=["https://a (ValueError: x)"])
    notification.notify_result(text, [])
    assert _sent_mails(sns) == [
        (FAILURE_TOPIC, "[giut-ai] Failure: extraction (failed 1)")
    ]

    notification.notify_result(_image_result([2]), [])
    assert _sent_mails(sns)[1:] == [
        (SUCCESS_TOPIC, "[giut-ai] Success: backend response (success 2, failed 1)")
    ]


def test_last_stage_rejection_still_sends_earlier_success(sns, fake_attempt_s3):
    notification.notify_result(_text_result([1]), ["s3://text"])
    notification.notify_result(_image_result([2, 3], status_code=400), ["s3://image"])

    assert _sent_mails(sns) == [
        (FAILURE_TOPIC, "[giut-ai] Failure: backend response 400 (success 0, failed 2)"),
        (SUCCESS_TOPIC, "[giut-ai] Success: backend response (success 1, failed 2)"),
    ]
    merged = _message_json(sns.published[1]["Message"])
    assert merged["body"] == [{"id": 1}]
    assert _status_codes(merged) == {"text": 201, "image": 400}
    assert merged["log_files"] == ["s3://text", "s3://image"]
    assert fake_attempt_s3.objects == {}


def test_all_stages_rejected_sends_no_success_mail(sns, fake_attempt_s3):
    notification.notify_result(_text_result([1], status_code=422), [])
    notification.notify_result(_image_result([2], status_code=422), [])
    assert [topic for topic, _ in _sent_mails(sns)] == [FAILURE_TOPIC, FAILURE_TOPIC]
    assert fake_attempt_s3.objects == {}


def test_reprocessed_text_result_replaces_pending_one(sns):
    """같은 구간을 다시 처리하면 이전에 보관한 결과와 중복해서 합치지 않음"""
    notification.notify_result(_text_result([1, 2]), [])
    notification.notify_result(_text_result([3]), [])
    notification.notify_result(_image_result([4]), [])

    (call,) = sns.published
    message = _message_json(call["Message"])
    assert message["body"] == [{"id": 3}, {"id": 4}]
    assert message["success_count"] == 2


def test_other_window_results_are_not_mixed(sns):
    other = {**_text_result([9]), "context_s3_key": "ctx/20261229T0000.json"}
    notification.notify_result(other, [])
    notification.notify_result(_text_result([1]), [])
    notification.notify_result(_image_result([2]), [])

    (call,) = sns.published
    assert _message_json(call["Message"])["body"] == [{"id": 1}, {"id": 2}]
    # 아직 이미지 단계가 끝나지 않은 다른 구간의 결과는 그대로 남음
    pending = pending_results.load_pending_result("ctx/20261229T0000.json")
    assert pending["body"] == [{"id": 9}]


def test_pending_results_are_kept_if_publish_fails(sns):
    notification.notify_result(_text_result([1]), [])
    sns.error = RuntimeError("sns down")
    notification.notify_result(_image_result([2]), [])

    assert sns.published == []
    pending = pending_results.load_pending_result(TEXT_KEY)
    assert pending["body"] == [{"id": 1}]


def test_pending_delete_failure_does_not_affect_mail(sns, fake_attempt_s3, monkeypatch):
    def denied(**kwargs):
        raise ClientError({"Error": {"Code": "AccessDenied"}}, "DeleteObject")

    monkeypatch.setattr(fake_attempt_s3, "delete_object", denied)
    notification.notify_result(_text_result([1]), [])
    notification.notify_result(_image_result([2]), [])
    assert [topic for topic, _ in _sent_mails(sns)] == [SUCCESS_TOPIC]


def test_merges_bodies_that_are_not_lists(sns):
    text, image = _text_result([1]), _image_result([2], status_code=200)
    text["backend_response"]["body"] = {"message": "등록됨"}
    image["backend_response"]["body"] = "OK"
    notification.notify_result(text, [])
    notification.notify_result(image, [])

    (call,) = sns.published
    message = _message_json(call["Message"])
    assert message["body"] == [{"message": "등록됨"}, "OK"]
    assert _status_codes(message) == {"text": 201, "image": 200}


def test_pending_results_are_stored_apart_from_contexts(fake_attempt_s3, monkeypatch):
    """컨텍스트 문서나 다른 단계의 결과를 덮어쓰지 않도록 별도 경로에 단계별로 저장"""
    monkeypatch.setattr(settings, "BATCH_CONTEXT_S3_PREFIX", "ctx")
    assert pending_results.load_pending_result(TEXT_KEY) is None

    stage = {"success_count": 1, "failed_count": 0, "response": RESPONSE}
    pending_results.save_pending_result(TEXT_KEY, stage)
    pending_results.save_pending_result(IMAGE_KEY, stage)
    assert list(fake_attempt_s3.objects) == [
        "ctx/pending_results/20261230T0000.json",
        "ctx/pending_results/20261230T0000_image.json",
    ]
    assert pending_results.load_pending_result(TEXT_KEY) == stage

    pending_results.clear_pending_result(TEXT_KEY)
    assert pending_results.load_pending_result(TEXT_KEY) is None
    assert pending_results.load_pending_result(IMAGE_KEY) == stage


def _finish_next_stage_around_save(monkeypatch, store, finish, *, before_save):
    """텍스트 결과를 보관하기 직전 또는 직후에 다음 단계가 끝나는 상황을 재현"""
    put_object = store.put_object

    def put_with_race(**kwargs):
        monkeypatch.setattr(store, "put_object", put_object)
        if before_save:
            finish()
        put_object(**kwargs)
        if not before_save:
            finish()

    monkeypatch.setattr(store, "put_object", put_with_race)


def _mark_processed(context_key):
    batch_context.save_batch_context(
        context_key, {"processed_at": "2026-12-30T01:00:00"}
    )


@pytest.mark.parametrize(
    "before_save, bodies",
    [
        # 이미지 단계가 텍스트 결과를 못 보고 끝남 → 각각 알림
        (True, [[{"id": 2}], [{"id": 1}]]),
        # 이미지 단계가 보관된 텍스트 결과를 합쳐 보냄 → 다시 보내지 않음
        (False, [[{"id": 1}, {"id": 2}]]),
    ],
)
def test_no_result_is_lost_when_stages_finish_together(
    sns, fake_attempt_s3, monkeypatch, before_save, bodies
):
    def finish_image():
        _mark_processed(IMAGE_KEY)
        notification.notify_result(_image_result([2]), [])

    _finish_next_stage_around_save(
        monkeypatch, fake_attempt_s3, finish_image, before_save=before_save
    )
    notification.notify_result(_text_result([1]), [])

    assert [_message_json(call["Message"])["body"] for call in sns.published] == bodies
    assert not [key for key in fake_attempt_s3.objects if "pending_results" in key]


def test_simultaneous_text_result_does_not_overwrite_image_result(
    sns, fake_attempt_s3, monkeypatch
):
    """base64 재시도가 남은 이미지 단계와 텍스트 단계가 동시에 보관해도 둘 다 알림"""

    def finish_image():
        _mark_processed(IMAGE_KEY)
        notification.notify_result(_image_result([2], has_base64=True), [])

    _finish_next_stage_around_save(
        monkeypatch, fake_attempt_s3, finish_image, before_save=True
    )
    notification.notify_result(_text_result([1]), [])
    notification.notify_result(_base64_result([3]), [])

    assert [_message_json(call["Message"])["body"] for call in sns.published] == [
        [{"id": 1}],
        [{"id": 2}, {"id": 3}],
    ]
    assert not [key for key in fake_attempt_s3.objects if "pending_results" in key]


def _fail_loading(monkeypatch, store, name):
    get_object = store.get_object

    def denied(Bucket, Key):
        if Key.endswith(f"/pending_results/{name}"):
            raise ClientError({"Error": {"Code": "SlowDown"}}, "GetObject")
        return get_object(Bucket=Bucket, Key=Key)

    monkeypatch.setattr(store, "get_object", denied)
    return lambda: monkeypatch.setattr(store, "get_object", get_object)


def test_load_failure_in_image_stage_keeps_text_result(sns, fake_attempt_s3, monkeypatch):
    """3단계 중 이미지 단계에서만 읽기가 실패해도 마지막 메일에 텍스트 결과가 남음"""
    notification.notify_result(_text_result([1]), [])
    restore = _fail_loading(monkeypatch, fake_attempt_s3, "20261230T0000.json")
    notification.notify_result(_image_result([2], has_base64=True), [])
    restore()
    notification.notify_result(_base64_result([3]), [])

    (call,) = sns.published
    assert _message_json(call["Message"])["body"] == [{"id": 1}, {"id": 2}, {"id": 3}]
    assert fake_attempt_s3.objects == {}


def test_load_failure_in_last_stage_keeps_unread_result(sns, fake_attempt_s3, monkeypatch):
    """메일에 담기지 않은(읽지 못한) 결과는 남기고, 메일에 담은 결과만 지움"""
    notification.notify_result(_text_result([1]), [])
    notification.notify_result(_image_result([2], has_base64=True), [])
    restore = _fail_loading(monkeypatch, fake_attempt_s3, "20261230T0000.json")
    notification.notify_result(_base64_result([3]), [])
    restore()

    (call,) = sns.published
    message = _message_json(call["Message"])
    assert message["body"] == [{"id": 2}, {"id": 3}]
    assert _status_codes(message) == {
        "text": "확인 안 됨",
        "image": 201,
        "image_base64": 201,
    }
    pending = pending_results.load_pending_result(TEXT_KEY)
    assert pending["body"] == [{"id": 1}]
    assert pending_results.load_pending_result(IMAGE_KEY) is None


def test_unread_result_is_kept_if_no_mail_was_sent(sns, fake_attempt_s3, monkeypatch):
    """읽지 못한 단계에 등록된 게시물이 있을 수 있으므로 모두 필터링됐다고 알리지 않음"""
    notification.notify_result(_text_result([1]), [])
    restore = _fail_loading(monkeypatch, fake_attempt_s3, "20261230T0000.json")
    notification.notify_result(_image_result(None, filtered=1), [])
    restore()

    assert sns.published == []
    pending = pending_results.load_pending_result(TEXT_KEY)
    assert pending["body"] == [{"id": 1}]


def test_result_saved_while_last_stage_is_sending_is_not_deleted(
    sns, fake_attempt_s3, monkeypatch
):
    """마지막 단계가 읽은 뒤에 보관된 결과를 지우면 어느 메일에도 담기지 않음"""
    stage = {"success_count": 1, "failed_count": 0, "response": RESPONSE, "log_files": []}
    publish = sns.publish

    def publish_after_text_saved(**kwargs):
        pending_results.save_pending_result(TEXT_KEY, stage)
        publish(**kwargs)

    monkeypatch.setattr(sns, "publish", publish_after_text_saved)
    notification.notify_result(_image_result([2]), [])
    assert pending_results.load_pending_result(TEXT_KEY) == stage


def test_merges_response_without_body(sns):
    text, image = _text_result([1]), _image_result([2])
    del text["backend_response"]["body"]
    notification.notify_result(text, [])
    notification.notify_result(image, [])

    (call,) = sns.published
    message = _message_json(call["Message"])
    assert message["body"] == [{"id": 2}] and message["success_count"] == 2


def _fail_stage(context_key, doc, error, failed_count=None):
    """context_key 단계가 마지막 시도까지 예외로 끝난 상황"""
    batch_context.save_batch_context(context_key, doc)
    error.context_s3_key = context_key
    if failed_count is not None:
        error.failed_count = failed_count
    return notification.notify_error(error, EVENT, CONTEXT, [f"s3://{context_key}"])


def _backend_error(status_code):
    response = requests.Response()
    response.status_code = status_code
    response._content = b'{"message": "error"}'
    return backend_client.BackendResponseError("x", response=response)


IMAGE_DOC = {
    "text_context_key": TEXT_KEY,
    "contexts": {"p-1": {}, "p-2": {}, "p-3": {}},
}


@pytest.mark.parametrize(
    "error, failed_count, status, expected_failed",
    [
        (_backend_error(503), 2, 503, 2),
        # 전송 전에 실패해 건수를 모르면 그 단계의 전체 페이지
        (RuntimeError("openai down"), None, "실패 (RuntimeError)", 3),
    ],
)
def test_final_image_failure_sends_earlier_success(
    sns, error, failed_count, status, expected_failed
):
    """이미지 단계가 최종 실패해도 이미 등록된 텍스트 결과를 알림"""
    notification.notify_result(_text_result([1]), ["s3://text"])
    assert _fail_stage(IMAGE_KEY, IMAGE_DOC, error, failed_count) is True

    assert sorted(topic for topic, _ in _sent_mails(sns)) == [FAILURE_TOPIC, SUCCESS_TOPIC]
    (call,) = [c for c in sns.published if c["TopicArn"] == SUCCESS_TOPIC]
    assert _message_json(call["Message"]) == {
        "text_status_code": 201,
        "image_status_code": status,
        "success_count": 1,
        "failed_count": expected_failed,
        "body": [{"id": 1}],
        "log_files": ["s3://text", f"s3://{IMAGE_KEY}"],
    }
    assert pending_results.load_pending_result(TEXT_KEY) is None


def test_failure_before_last_attempt_keeps_pending_result(sns, attempt_store):
    notification.notify_result(_text_result([1]), [])
    assert _fail_stage(IMAGE_KEY, IMAGE_DOC, _backend_error(503)) is False
    assert sns.published == []
    assert pending_results.load_pending_result(TEXT_KEY) is not None


def test_final_text_failure_is_shown_in_image_mail(sns):
    """이미지 배치를 제출한 뒤 텍스트 단계가 최종 실패한 경우"""
    doc = {"image_context_s3_key": IMAGE_KEY, "contexts": {"p-1": {}}}
    _fail_stage(TEXT_KEY, doc, _backend_error(500), 1)
    notification.notify_result(_image_result([2]), [])

    assert [topic for topic, _ in _sent_mails(sns)] == [FAILURE_TOPIC, SUCCESS_TOPIC]
    message = _message_json(sns.published[1]["Message"])
    assert _status_codes(message) == {"text": 500, "image": 201}
    assert (message["success_count"], message["failed_count"]) == (1, 1)


def test_filtered_count_includes_stage_failed_after_post(sns):
    """전송할 것이 없던 텍스트 단계가 수집 상태 저장에서 최종 실패해도 필터링 건수에 포함"""
    doc = {
        "image_context_s3_key": IMAGE_KEY,
        "image_custom_ids": ["p-3"],
        "contexts": {"p-1": {}, "p-2": {}, "p-3": {}},
        "backend_sent_at": "2026-12-30T01:00:00",
        "sent_count": 0,
    }
    _fail_stage(TEXT_KEY, doc, RuntimeError("s3 down"))
    notification.notify_result(_image_result(None, filtered=1), [])

    assert [topic for topic, _ in _sent_mails(sns)] == [FAILURE_TOPIC, SUCCESS_TOPIC]
    assert _message_json(sns.published[1]["Message"])["filtered_count"] == 3


def test_final_failure_without_earlier_success_sends_only_failure(sns):
    _fail_stage(TEXT_KEY, {"contexts": {"p-1": {}}}, _backend_error(500), 1)
    assert [topic for topic, _ in _sent_mails(sns)] == [FAILURE_TOPIC]


def test_failure_mail_is_sent_even_if_stage_doc_cannot_be_read(
    sns, fake_attempt_s3, monkeypatch
):
    def denied(**kwargs):
        raise ClientError({"Error": {"Code": "AccessDenied"}}, "GetObject")

    monkeypatch.setattr(fake_attempt_s3, "get_object", denied)
    assert _fail_stage(IMAGE_KEY, IMAGE_DOC, _backend_error(503)) is True
    assert [topic for topic, _ in _sent_mails(sns)] == [FAILURE_TOPIC]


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

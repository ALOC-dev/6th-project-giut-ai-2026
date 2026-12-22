"""외부 호출(S3, 백엔드, OpenAI) 실패 처리 테스트"""

import asyncio
import io
import json
from types import SimpleNamespace

from botocore.exceptions import ClientError
import pytest
import requests

from services import backend_client
from services.batch import jobs as batch_jobs
from storage import collector_state


# ---------- 수집 상태 S3 오류 ----------


class FakeS3:
    def __init__(self, body=None, error_code=None):
        self.body = body
        self.error_code = error_code
        self.put = None

    def get_object(self, Bucket, Key):
        if self.error_code:
            raise ClientError({"Error": {"Code": self.error_code}}, "GetObject")
        return {"Body": io.BytesIO(self.body.encode("utf-8"))}

    def put_object(self, Bucket, Key, Body, ContentType):
        self.put = json.loads(Body)


def test_collector_state_missing_object_is_empty(monkeypatch):
    monkeypatch.setattr(collector_state, "s3_client", FakeS3(error_code="NoSuchKey"))
    assert collector_state.load_collector_state() == {}


@pytest.mark.parametrize(
    "s3",
    [
        FakeS3(error_code="AccessDenied"),
        FakeS3(error_code="SlowDown"),
        FakeS3(body="{broken"),
        FakeS3(body="[1, 2]"),
    ],
)
def test_collector_state_errors_propagate(monkeypatch, s3):
    monkeypatch.setattr(collector_state, "s3_client", s3)
    with pytest.raises((ClientError, ValueError)):
        collector_state.load_collector_state()

    # 저장 시에도 기존 상태를 읽지 못하면 덮어쓰지 않음
    with pytest.raises((ClientError, ValueError)):
        collector_state.save_collector_state({"uos": None})
    assert s3.put is None


# ---------- 백엔드 전송 재시도 ----------


def _response(status_code: int) -> requests.Response:
    response = requests.Response()
    response.status_code = status_code
    response._content = b"{}"
    return response


@pytest.fixture
def backend(monkeypatch):
    calls = []
    outcomes = []

    def fake_post(url, json, headers, timeout):
        calls.append(json)
        outcome = outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return _response(outcome)

    monkeypatch.setattr(backend_client.requests, "post", fake_post)
    monkeypatch.setattr(backend_client.time, "sleep", lambda seconds: None)
    monkeypatch.setattr(backend_client, "write_backend_request_log", lambda *a, **k: None)
    monkeypatch.setattr(
        backend_client._competition_list_adapter, "validate_python", lambda v: v
    )
    monkeypatch.setattr(
        backend_client._competition_list_adapter,
        "dump_python",
        lambda v, mode: v,
    )
    return SimpleNamespace(calls=calls, outcomes=outcomes)


@pytest.mark.parametrize(
    "first", [503, 429, requests.ConnectionError("reset"), requests.Timeout()]
)
def test_backend_retries_transient_errors(backend, first):
    backend.outcomes.extend([first, 201])
    response = backend_client.post_competitions([{"title": "a"}], "key")
    assert response.status_code == 201
    assert len(backend.calls) == 2


@pytest.mark.parametrize("status_code", [400, 401, 403, 408, 422])
def test_backend_does_not_retry_client_errors(backend, status_code):
    # 429를 제외한 4xx는 호출 안에서 재시도하지 않음
    # (401/403/408은 is_permanent_error가 False라 Lambda 재시도로 넘어감)
    backend.outcomes.extend([status_code, 201])
    with pytest.raises(requests.HTTPError):
        backend_client.post_competitions([{"title": "a"}], "key")
    assert len(backend.calls) == 1


def test_backend_retry_policy_sets_are_consistent():
    # 바로 재시도하는 코드 중 4xx는 영구 실패로 분류되면 안 됨
    for code in backend_client.RETRYABLE_STATUS_CODES:
        exc = requests.HTTPError(response=_response(code))
        assert backend_client.is_permanent_error(exc) is False


def test_backend_requires_api_key(backend):
    with pytest.raises(ValueError):
        backend_client.post_competitions([{"title": "a"}], "  ")
    assert backend.calls == []


def test_backend_gives_up_after_max_attempts(backend):
    backend.outcomes.extend([502] * backend_client.MAX_ATTEMPTS + [201])
    with pytest.raises(requests.HTTPError):
        backend_client.post_competitions([{"title": "a"}], "key")
    assert len(backend.calls) == backend_client.MAX_ATTEMPTS


@pytest.mark.parametrize(
    "status_code, permanent",
    [(400, True), (422, True), (401, False), (403, False), (408, False),
     (429, False), (500, False), (503, False)],
)
def test_is_permanent_error(status_code, permanent):
    exc = requests.HTTPError(response=_response(status_code))
    assert backend_client.is_permanent_error(exc) is permanent
    assert backend_client.is_permanent_error(requests.HTTPError()) is False


# ---------- 배치 생성 실패 시 입력 파일 정리 ----------


def test_submit_batch_deletes_input_file_when_create_fails(monkeypatch):
    deleted = []
    saved = {}

    class Files:
        async def create(self, file, purpose):
            return SimpleNamespace(id="file-1")

        async def delete(self, file_id):
            deleted.append(file_id)

    class Batches:
        async def create(self, **kwargs):
            raise RuntimeError("openai down")

    async def ensure(request_type):
        pass

    monkeypatch.setattr(
        batch_jobs, "client", SimpleNamespace(files=Files(), batches=Batches())
    )
    monkeypatch.setattr(batch_jobs, "ensure_batch_webhook", ensure)
    monkeypatch.setattr(
        batch_jobs, "save_batch_context", lambda k, d: saved.__setitem__(k, dict(d))
    )

    document = {"window_start": None, "window_end": None, "contexts": {}}
    with pytest.raises(RuntimeError, match="openai down"):
        asyncio.run(batch_jobs.submit_batch("text", [{"a": 1}], "key", document))

    assert deleted == ["file-1"]
    assert "batch_id" not in document


# ---------- 완료되지 못한 배치 재제출 ----------


@pytest.fixture
def resubmit_env(monkeypatch):
    env = SimpleNamespace(created=[], saved={}, save_error=None)

    class Batches:
        async def create(self, **kwargs):
            env.created.append(kwargs)
            return SimpleNamespace(id=f"batch-new-{len(env.created)}")

    async def ensure(request_type):
        pass

    def save(key, document):
        if env.save_error:
            raise env.save_error
        env.saved[key] = dict(document)

    monkeypatch.setattr(batch_jobs, "client", SimpleNamespace(batches=Batches()))
    monkeypatch.setattr(batch_jobs, "ensure_batch_webhook", ensure)
    monkeypatch.setattr(batch_jobs, "save_batch_context", save)
    return env


def test_resubmit_batch_reuses_input_file_and_records_history(resubmit_env):
    document = {
        "window_start": "2026-11-29T00:00:00+09:00",
        "window_end": "2026-11-29T12:00:00+09:00",
        "input_file_id": "file-1",
        "batch_id": "batch-old",
        "contexts": {},
    }

    new_id = asyncio.run(
        batch_jobs.resubmit_batch("text", "key", document, "batch-old", "expired")
    )

    created = resubmit_env.created[0]
    assert created["input_file_id"] == "file-1"
    assert created["metadata"]["request_type"] == "text"
    assert created["metadata"]["context_s3_key"] == "key"
    saved = resubmit_env.saved["key"]
    assert saved["batch_id"] == new_id
    assert saved["resubmit_count"] == 1
    assert saved["previous_batches"] == [{"batch_id": "batch-old", "status": "expired"}]

    # 두 번째 재제출은 횟수와 이력을 누적
    asyncio.run(
        batch_jobs.resubmit_batch("text", "key", document, new_id, "failed")
    )
    assert resubmit_env.saved["key"]["resubmit_count"] == 2
    assert len(resubmit_env.saved["key"]["previous_batches"]) == 2


def test_resubmit_batch_save_failure_propagates(resubmit_env):
    resubmit_env.save_error = RuntimeError("s3 down")
    document = {"input_file_id": "file-1", "batch_id": "batch-old", "contexts": {}}

    with pytest.raises(RuntimeError, match="s3 down"):
        asyncio.run(
            batch_jobs.resubmit_batch("image", "key", document, "batch-old", "failed")
        )
    # 배치는 이미 만들어졌으므로 예외를 전파해 Lambda 재시도 시 원인을 추적할 수 있게 함
    assert len(resubmit_env.created) == 1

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


def test_backend_does_not_retry_client_errors(backend):
    backend.outcomes.extend([400, 201])
    with pytest.raises(requests.HTTPError):
        backend_client.post_competitions([{"title": "a"}], "key")
    assert len(backend.calls) == 1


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

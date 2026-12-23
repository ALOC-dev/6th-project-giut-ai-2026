"""외부 호출(S3, 백엔드, OpenAI) 실패 처리 테스트"""

import asyncio
import io
import json
from datetime import datetime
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


def test_backend_requires_x_ai_api_key(backend):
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


async def _aiter(items):
    for item in items:
        yield item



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

        def list(self, limit=None):
            return _aiter([])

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


FAILED_CREATED_AT = 1764370800


@pytest.fixture
def resubmit_env(monkeypatch):
    # listed: batches.list가 돌려줄 배치 (최신순), created: 새로 만든 배치 인자
    env = SimpleNamespace(created=[], listed=[], saved={}, save_error=None)

    class Batches:
        async def create(self, **kwargs):
            env.created.append(kwargs)
            batch = SimpleNamespace(
                id=f"batch-new-{len(env.created)}",
                metadata=kwargs["metadata"],
                created_at=FAILED_CREATED_AT + len(env.created),
            )
            env.listed.insert(0, batch)
            return batch

        def list(self, limit=None):
            return _aiter(list(env.listed))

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


def _resubmit(document, failed_batch_id="batch-old", status="failed", key="key"):
    return asyncio.run(
        batch_jobs.resubmit_batch(
            "text", key, document, failed_batch_id, status, FAILED_CREATED_AT
        )
    )


def test_resubmit_batch_reuses_input_file_and_records_history(resubmit_env):
    document = {
        "window_start": "2026-11-29T00:00:00+09:00",
        "window_end": "2026-11-29T12:00:00+09:00",
        "input_file_id": "file-1",
        "batch_id": "batch-old",
        "contexts": {},
    }

    new_id = _resubmit(document, status="expired")

    created = resubmit_env.created[0]
    assert created["input_file_id"] == "file-1"
    assert created["metadata"]["request_type"] == "text"
    assert created["metadata"]["context_s3_key"] == "key"
    assert created["metadata"]["resubmit_of"] == "batch-old"
    saved = resubmit_env.saved["key"]
    assert saved["batch_id"] == new_id
    assert saved["resubmit_count"] == 1
    assert saved["previous_batches"] == [{"batch_id": "batch-old", "status": "expired"}]

    # 두 번째 재제출은 횟수와 이력을 누적
    _resubmit(document, failed_batch_id=new_id)
    assert len(resubmit_env.created) == 2
    assert resubmit_env.saved["key"]["resubmit_count"] == 2
    assert len(resubmit_env.saved["key"]["previous_batches"]) == 2


def test_resubmit_batch_retry_after_save_failure_reuses_created_batch(resubmit_env):
    """배치 생성 후 저장이 실패해 Lambda가 재시도해도 배치를 다시 만들지 않음"""
    resubmit_env.save_error = RuntimeError("s3 down")
    document = {"input_file_id": "file-1", "batch_id": "batch-old", "contexts": {}}

    with pytest.raises(RuntimeError, match="s3 down"):
        _resubmit(dict(document))
    assert len(resubmit_env.created) == 1

    # Lambda 재시도: S3에는 이전 문서가 그대로 남아 있음
    resubmit_env.save_error = None
    new_id = _resubmit(dict(document))

    assert len(resubmit_env.created) == 1
    assert new_id == "batch-new-1"
    saved = resubmit_env.saved["key"]
    assert saved["batch_id"] == new_id
    assert saved["resubmit_count"] == 1
    assert saved["previous_batches"] == [{"batch_id": "batch-old", "status": "failed"}]


def test_resubmit_batch_ignores_unrelated_batches(resubmit_env):
    resubmit_env.listed = [
        # 다른 컨텍스트 문서의 재제출 배치
        SimpleNamespace(
            id="other-ctx",
            metadata={"resubmit_of": "batch-old", "context_s3_key": "other"},
            created_at=FAILED_CREATED_AT + 5,
        ),
        # 같은 문서의 일반 배치 (재제출 아님)
        SimpleNamespace(
            id="plain",
            metadata={"context_s3_key": "key"},
            created_at=FAILED_CREATED_AT + 3,
        ),
        # 실패한 배치보다 먼저 만들어진 배치는 조회 범위 밖
        SimpleNamespace(
            id="too-old",
            metadata={"resubmit_of": "batch-old", "context_s3_key": "key"},
            created_at=FAILED_CREATED_AT - 1,
        ),
    ]
    document = {"input_file_id": "file-1", "batch_id": "batch-old", "contexts": {}}

    new_id = _resubmit(document)

    assert len(resubmit_env.created) == 1
    assert new_id == "batch-new-1"


# ---------- 배치 생성 후 저장 실패 시 재시도 ----------

WINDOW_END = "2026-11-29T12:00:00+09:00"
WINDOW_END_TS = int(datetime.fromisoformat(WINDOW_END).timestamp())


@pytest.fixture
def submit_env(monkeypatch):
    # store: S3 문서, listed: batches.list 결과(최신순), fail_saves: 실패시킬 저장 순번(1부터)
    env = SimpleNamespace(
        store={}, listed=[], created=[], uploaded=[], saves=0, fail_saves=set()
    )

    class Files:
        async def create(self, file, purpose):
            env.uploaded.append(file[1].decode("utf-8"))
            return SimpleNamespace(id=f"file-{len(env.uploaded)}")

    class Batches:
        async def create(self, **kwargs):
            env.created.append(kwargs)
            batch = SimpleNamespace(
                id=f"batch-{len(env.created)}",
                metadata=kwargs["metadata"],
                created_at=WINDOW_END_TS + 60 * len(env.created),
            )
            env.listed.insert(0, batch)
            return batch

        def list(self, limit=None):
            return _aiter(list(env.listed))

    async def ensure(request_type):
        pass

    def save(key, document):
        env.saves += 1
        if env.saves in env.fail_saves:
            raise RuntimeError("s3 down")
        env.store[key] = json.loads(json.dumps(document, default=str))

    def load(key):
        return json.loads(json.dumps(env.store[key]))

    monkeypatch.setattr(
        batch_jobs, "client", SimpleNamespace(files=Files(), batches=Batches())
    )
    monkeypatch.setattr(batch_jobs, "ensure_batch_webhook", ensure)
    monkeypatch.setattr(batch_jobs, "save_batch_context", save)
    monkeypatch.setattr(batch_jobs, "load_batch_context", load)
    return env


def _submit(contexts, key="key"):
    document = {
        "window_start": "2026-11-29T00:00:00+09:00",
        "window_end": WINDOW_END,
        "batch_id": None,
        "input_file_id": None,
        "contexts": contexts,
    }
    batch_id = asyncio.run(
        batch_jobs.submit_batch("text", [{"custom_id": c} for c in contexts], key, document)
    )
    return batch_id, document


def test_submit_batch_retry_after_save_failure_reuses_created_batch(submit_env):
    # 1번째 저장(배치 생성 전)은 성공, 2번째 저장(batch_id 기록)은 실패
    submit_env.fail_saves = {2}
    with pytest.raises(RuntimeError, match="s3 down"):
        _submit({"uos-0": {"n": "a"}})
    assert submit_env.store["key"]["batch_id"] is None

    # 재시도: 그 사이 새 글이 수집돼 custom_id 대응이 달라짐
    batch_id, document = _submit({"uos-0": {"n": "new"}, "uos-1": {"n": "a"}})

    assert len(submit_env.created) == 1
    assert len(submit_env.uploaded) == 1  # 입력 파일도 다시 올리지 않음
    assert batch_id == "batch-1"
    # 배치 입력과 맞는 처음 문서를 유지하고 batch_id만 기록
    assert submit_env.store["key"]["batch_id"] == "batch-1"
    assert submit_env.store["key"]["contexts"] == {"uos-0": {"n": "a"}}
    assert document["contexts"] == {"uos-0": {"n": "a"}}


def test_submit_batch_reuse_keeps_document_progress(submit_env):
    """이미 결과 처리·재제출이 진행된 문서는 덮어쓰지 않음"""
    _submit({"uos-0": {"n": "a"}})
    submit_env.store["key"]["batch_id"] = "batch-resubmitted"
    submit_env.store["key"]["processed_at"] = "2026-11-29T13:00:00+09:00"

    batch_id, document = _submit({"uos-0": {"n": "a"}})

    assert batch_id == "batch-resubmitted"
    assert submit_env.store["key"]["processed_at"]
    assert len(submit_env.created) == 1


def test_submit_batch_ignores_other_and_resubmitted_batches(submit_env):
    submit_env.listed = [
        SimpleNamespace(
            id="other-key",
            metadata={"context_s3_key": "other"},
            created_at=WINDOW_END_TS + 10,
        ),
        SimpleNamespace(
            id="resubmitted",
            metadata={"context_s3_key": "key", "resubmit_of": "x"},
            created_at=WINDOW_END_TS + 5,
        ),
        # 수집 구간 끝보다 먼저 만들어진 배치는 이번 구간의 배치가 아님
        SimpleNamespace(
            id="before-window",
            metadata={"context_s3_key": "key"},
            created_at=WINDOW_END_TS - 1,
        ),
    ]

    batch_id, _ = _submit({"uos-0": {"n": "a"}})

    assert batch_id == "batch-1"
    assert len(submit_env.created) == 1


def test_submit_batch_propagates_lookup_failure_before_any_side_effect(
    submit_env, monkeypatch
):
    """기존 배치 조회가 실패하면 업로드·배치 생성 전에 예외 전파 (재시도해도 중복 위험 없음)"""

    def failing_list(limit=None):
        raise RuntimeError("openai list down")

    monkeypatch.setattr(batch_jobs.client.batches, "list", failing_list)

    with pytest.raises(RuntimeError, match="openai list down"):
        _submit({"uos-0": {"n": "a"}})

    assert submit_env.uploaded == []
    assert submit_env.created == []
    assert submit_env.store == {}


@pytest.mark.parametrize(
    "window_end, expected",
    [
        (WINDOW_END, WINDOW_END_TS),  # ISO 문자열 (S3에서 읽은 문서)
        (datetime.fromisoformat(WINDOW_END), WINDOW_END_TS),  # datetime (수집 직후 문서)
    ],
)
def test_lookup_start_uses_window_end(window_end, expected):
    assert batch_jobs._lookup_start({"window_end": window_end}) == expected


@pytest.mark.parametrize(
    "window_end",
    [
        None,  # 값 없음
        "not-a-date",  # 파싱 실패
        "2026-11-29T12:00:00",  # 시간대 없는 문자열
        datetime(2026, 11, 29, 12),  # 시간대 없는 datetime
    ],
)
def test_lookup_start_falls_back_to_recent_window(window_end, monkeypatch):
    now = 1_800_000_000
    monkeypatch.setattr(batch_jobs.time, "time", lambda: now)

    start = batch_jobs._lookup_start({"window_end": window_end})

    assert start == now - int(batch_jobs._DEFAULT_LOOKUP_WINDOW.total_seconds())

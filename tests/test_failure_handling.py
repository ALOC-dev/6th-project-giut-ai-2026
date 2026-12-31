"""외부 호출(S3, 백엔드, OpenAI) 실패 처리 테스트"""

import asyncio
import io
import json
from datetime import datetime, timezone
from types import SimpleNamespace

from botocore.exceptions import ClientError
import pytest
import requests

from services import backend_client
from services.batch import jobs as batch_jobs
from storage import batch_context, collector_state


@pytest.fixture(autouse=True)
def sleeps(monkeypatch):
    """배치 목록 반영 대기를 실제로 기다리지 않고 대기 시간(초)만 기록"""
    calls = []

    async def fake_sleep(seconds):
        calls.append(seconds)

    monkeypatch.setattr(batch_jobs, "_sleep", fake_sleep)
    return calls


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

URL = "https://backend.test/batch"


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
        assert url == URL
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
    response = backend_client.post_competitions([{"title": "a"}], "key", URL)
    assert response.status_code == 201
    assert len(backend.calls) == 2


@pytest.mark.parametrize("status_code", [400, 401, 403, 408, 422])
def test_backend_does_not_retry_client_errors(backend, status_code):
    # 429를 제외한 4xx는 호출 안에서 재시도하지 않음
    # (401/403/408은 is_permanent_error가 False라 Lambda 재시도로 넘어감)
    backend.outcomes.extend([status_code, 201])
    with pytest.raises(requests.HTTPError):
        backend_client.post_competitions([{"title": "a"}], "key", URL)
    assert len(backend.calls) == 1


def test_backend_requires_x_ai_api_key(backend):
    with pytest.raises(ValueError):
        backend_client.post_competitions([{"title": "a"}], "  ", URL)
    assert backend.calls == []


def test_backend_gives_up_after_max_attempts(backend):
    backend.outcomes.extend([502] * backend_client.MAX_ATTEMPTS + [201])
    with pytest.raises(requests.HTTPError):
        backend_client.post_competitions([{"title": "a"}], "key", URL)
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



# ---------- 컨텍스트 문서 존재 여부 ----------


def test_batch_context_if_exists(monkeypatch):
    monkeypatch.setattr(batch_context, "_s3", FakeS3(body='{"batch_id": "b"}'))
    assert batch_context.load_batch_context_if_exists("k") == {"batch_id": "b"}

    monkeypatch.setattr(batch_context, "_s3", FakeS3(error_code="NoSuchKey"))
    assert batch_context.load_batch_context_if_exists("k") is None


def test_batch_context_if_exists_propagates_other_errors(monkeypatch):
    """권한 오류 등은 '문서 없음'으로 보면 중복 제출될 수 있으므로 예외 전파"""
    monkeypatch.setattr(batch_context, "_s3", FakeS3(error_code="AccessDenied"))
    with pytest.raises(ClientError):
        batch_context.load_batch_context_if_exists("k")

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
    monkeypatch.setattr(batch_jobs, "load_batch_context_if_exists", saved.get)
    monkeypatch.setattr(
        batch_jobs, "save_batch_context", lambda k, d: saved.__setitem__(k, dict(d))
    )

    batch_doc = {"window_start": None, "window_end": None, "contexts": {}}
    with pytest.raises(RuntimeError, match="openai down"):
        asyncio.run(batch_jobs.submit_batch("text", [{"a": 1}], "key", batch_doc))

    assert deleted == ["file-1"]
    assert "batch_id" not in batch_doc


# ---------- 완료되지 못한 배치 재제출 ----------


FAILED_CREATED_AT = 1764370800


@pytest.fixture
def resubmit_env(monkeypatch):
    # listed: batches.list가 돌려줄 배치 (최신순), created: 새로 만든 배치 인자
    # saved: S3 문서, fail_saves: 실패시킬 저장 순번(1부터)
    env = SimpleNamespace(created=[], listed=[], saved={}, saves=0, fail_saves=set())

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

    def save(key, batch_doc):
        env.saves += 1
        if env.saves in env.fail_saves:
            raise RuntimeError("s3 down")
        env.saved[key] = json.loads(json.dumps(batch_doc, default=str))

    monkeypatch.setattr(batch_jobs, "client", SimpleNamespace(batches=Batches()))
    monkeypatch.setattr(batch_jobs, "ensure_batch_webhook", ensure)
    monkeypatch.setattr(batch_jobs, "save_batch_context", save)
    return env


def _resubmit(batch_doc, failed_batch_id="batch-old", status="failed", key="key"):
    return asyncio.run(
        batch_jobs.resubmit_batch(
            "text", key, batch_doc, failed_batch_id, status, FAILED_CREATED_AT
        )
    )


def test_resubmit_batch_reuses_input_file_and_records_history(resubmit_env):
    batch_doc = {
        "window_start": "2026-11-29T00:00:00+09:00",
        "window_end": "2026-11-29T12:00:00+09:00",
        "input_file_id": "file-1",
        "batch_id": "batch-old",
        "contexts": {},
    }

    new_id = _resubmit(batch_doc, status="expired")

    created = resubmit_env.created[0]
    assert created["input_file_id"] == "file-1"
    assert created["metadata"]["request_type"] == "text"
    assert created["metadata"]["context_s3_key"] == "key"
    assert created["metadata"]["resubmit_of"] == "batch-old"
    saved = resubmit_env.saved["key"]
    assert saved["batch_id"] == new_id
    assert saved["resubmit_count"] == 1
    assert saved["previous_batches"] == [{"batch_id": "batch-old", "status": "expired"}]
    assert "pending_resubmit_of" not in saved  # 완료되면 표시를 지움

    # 두 번째 재제출은 횟수와 이력을 누적
    _resubmit(batch_doc, failed_batch_id=new_id)
    assert len(resubmit_env.created) == 2
    assert resubmit_env.saved["key"]["resubmit_count"] == 2
    assert len(resubmit_env.saved["key"]["previous_batches"]) == 2


def test_resubmit_batch_retry_after_save_failure_reuses_created_batch(resubmit_env):
    """배치 생성 후 저장이 실패해 Lambda가 재시도해도 배치를 다시 만들지 않음"""
    # 1번째 저장(생성 전 표시)은 성공, 2번째 저장(새 batch_id 기록)은 실패
    resubmit_env.fail_saves = {2}
    batch_doc = {"input_file_id": "file-1", "batch_id": "batch-old", "contexts": {}}

    with pytest.raises(RuntimeError, match="s3 down"):
        _resubmit(dict(batch_doc))
    assert len(resubmit_env.created) == 1
    assert resubmit_env.saved["key"]["batch_id"] == "batch-old"
    assert resubmit_env.saved["key"]["pending_resubmit_of"] == "batch-old"

    # Lambda 재시도: dispatcher가 S3 문서(표시가 남은 상태)를 다시 읽어 넘김
    new_id = _resubmit(dict(resubmit_env.saved["key"]))

    assert len(resubmit_env.created) == 1
    assert new_id == "batch-new-1"
    saved = resubmit_env.saved["key"]
    assert saved["batch_id"] == new_id
    assert saved["resubmit_count"] == 1
    assert saved["previous_batches"] == [{"batch_id": "batch-old", "status": "failed"}]
    assert "pending_resubmit_of" not in saved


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
    # 이전 실행이 생성 전 표시를 남김 → 목록을 조회해야 하는 경우
    batch_doc = {
        "input_file_id": "file-1",
        "batch_id": "batch-old",
        "pending_resubmit_of": "batch-old",
        "contexts": {},
    }

    new_id = _resubmit(batch_doc)

    assert len(resubmit_env.created) == 1
    assert new_id == "batch-new-1"


@pytest.fixture
def failing_resubmit_list(resubmit_env, monkeypatch):
    """재제출 시 배치 목록 조회가 실패하도록 만들고 호출 횟수를 기록"""
    calls = []

    def failing(limit=None):
        calls.append(limit)
        raise RuntimeError("openai list down")

    monkeypatch.setattr(batch_jobs.client.batches, "list", failing)
    return calls


def test_first_resubmit_does_not_need_batch_list(resubmit_env, failing_resubmit_list):
    """생성 전 표시가 없으면 이전에 만든 재제출 배치가 있을 수 없으므로 목록 조회 없이 생성"""
    batch_doc = {"input_file_id": "file-1", "batch_id": "batch-old", "contexts": {}}

    assert _resubmit(batch_doc) == "batch-new-1"
    assert failing_resubmit_list == []


def test_stale_marker_of_other_batch_does_not_need_batch_list(
    resubmit_env, failing_resubmit_list
):
    """표시가 다른 배치(이전 회차의 재제출) 것이면 이번 재제출과 무관"""
    batch_doc = {
        "input_file_id": "file-1",
        "batch_id": "batch-old",
        "pending_resubmit_of": "batch-older",
        "contexts": {},
    }

    assert _resubmit(batch_doc) == "batch-new-1"
    assert failing_resubmit_list == []


def test_resubmit_lookup_failure_propagates_when_marked(
    resubmit_env, failing_resubmit_list
):
    """표시가 있으면 이전 실행의 생성 여부를 목록으로만 알 수 있음 → 조회 실패 시 생성 전에 예외"""
    batch_doc = {
        "input_file_id": "file-1",
        "batch_id": "batch-old",
        "pending_resubmit_of": "batch-old",
        "contexts": {},
    }

    with pytest.raises(RuntimeError, match="openai list down"):
        _resubmit(batch_doc)
    assert failing_resubmit_list == [100]
    assert resubmit_env.created == []


def test_resubmit_marker_save_failure_creates_nothing(resubmit_env):
    """생성 전 표시 저장이 실패하면 배치를 만들지 않고 예외 (재시도해도 중복 없음)"""
    resubmit_env.fail_saves = {1}
    batch_doc = {"input_file_id": "file-1", "batch_id": "batch-old", "contexts": {}}

    with pytest.raises(RuntimeError, match="s3 down"):
        _resubmit(batch_doc)
    assert resubmit_env.created == []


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

    def save(key, batch_doc):
        env.saves += 1
        if env.saves in env.fail_saves:
            raise RuntimeError("s3 down")
        env.store[key] = json.loads(json.dumps(batch_doc, default=str))

    def load_if_exists(key):
        if key not in env.store:
            return None
        return json.loads(json.dumps(env.store[key]))

    monkeypatch.setattr(
        batch_jobs, "client", SimpleNamespace(files=Files(), batches=Batches())
    )
    monkeypatch.setattr(batch_jobs, "ensure_batch_webhook", ensure)
    monkeypatch.setattr(batch_jobs, "save_batch_context", save)
    monkeypatch.setattr(batch_jobs, "load_batch_context_if_exists", load_if_exists)
    return env


def _submit(page_contexts, key="key"):
    batch_doc = {
        "window_start": "2026-11-29T00:00:00+09:00",
        "window_end": WINDOW_END,
        "batch_id": None,
        "input_file_id": None,
        "contexts": page_contexts,
    }
    batch_id = asyncio.run(
        batch_jobs.submit_batch("text", [{"custom_id": c} for c in page_contexts], key, batch_doc)
    )
    return batch_id, batch_doc


def test_submit_batch_retry_after_save_failure_reuses_created_batch(submit_env):
    # 1번째 저장(배치 생성 전)은 성공, 2번째 저장(batch_id 기록)은 실패
    submit_env.fail_saves = {2}
    with pytest.raises(RuntimeError, match="s3 down"):
        _submit({"uos-0": {"n": "a"}})
    assert submit_env.store["key"]["batch_id"] is None

    # 재시도: 그 사이 새 글이 수집돼 custom_id 대응이 달라짐
    batch_id, batch_doc = _submit({"uos-0": {"n": "new"}, "uos-1": {"n": "a"}})

    assert len(submit_env.created) == 1
    assert len(submit_env.uploaded) == 1  # 입력 파일도 다시 올리지 않음
    assert batch_id == "batch-1"
    # 배치 입력과 맞는 처음 문서를 유지하고 batch_id만 기록
    assert submit_env.store["key"]["batch_id"] == "batch-1"
    assert submit_env.store["key"]["contexts"] == {"uos-0": {"n": "a"}}
    assert batch_doc["contexts"] == {"uos-0": {"n": "a"}}


def test_submit_batch_reuse_keeps_document_progress(submit_env):
    """이미 결과 처리·재제출이 진행된 문서는 덮어쓰지 않음"""
    _submit({"uos-0": {"n": "a"}})
    submit_env.store["key"]["batch_id"] = "batch-resubmitted"
    submit_env.store["key"]["processed_at"] = "2026-11-29T13:00:00+09:00"

    batch_id, batch_doc = _submit({"uos-0": {"n": "a"}})

    assert batch_id == "batch-resubmitted"
    assert submit_env.store["key"]["processed_at"]
    assert len(submit_env.created) == 1


def test_submit_batch_ignores_other_and_resubmitted_batches(submit_env):
    # 이전 실행이 문서를 저장한 뒤 배치 생성에 실패함 → 목록을 조회해야 하는 경우
    submit_env.store["key"] = _saved_before_create()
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


def _saved_before_create() -> dict:
    """이전 실행이 배치 생성 직전에 저장한 문서 (batch_id 없음)"""
    return {
        "window_start": "2026-11-29T00:00:00+09:00",
        "window_end": WINDOW_END,
        "batch_id": None,
        "input_file_id": "file-old",
        "contexts": {"uos-0": {"n": "a"}},
    }


@pytest.fixture
def failing_list(monkeypatch):
    """배치 목록 조회가 실패하도록 만들고 호출 횟수를 기록"""
    calls = []

    def failing(limit=None):
        calls.append(limit)
        raise RuntimeError("openai list down")

    monkeypatch.setattr(batch_jobs.client.batches, "list", failing)
    return calls


def test_first_submit_does_not_need_batch_list(submit_env, failing_list):
    """S3 문서가 없으면 이전에 만든 배치가 있을 수 없으므로 목록 조회 없이 제출"""
    batch_id, _ = _submit({"uos-0": {"n": "a"}})

    assert batch_id == "batch-1"
    assert failing_list == []


def test_saved_batch_id_is_reused_without_batch_list(submit_env, failing_list):
    """S3 문서에 batch_id가 있으면 목록 조회 없이 그 배치를 사용"""
    submit_env.store["key"] = {**_saved_before_create(), "batch_id": "batch-saved"}

    batch_id, _ = _submit({"uos-0": {"n": "a"}})

    assert batch_id == "batch-saved"
    assert submit_env.created == []
    assert failing_list == []


def test_lookup_failure_propagates_when_previous_batch_is_unknown(
    submit_env, failing_list
):
    """문서는 있는데 batch_id가 없으면 이전 배치 생성 여부를 목록으로만 알 수 있음
    → 조회 실패 시 업로드·배치 생성 전에 예외 전파 (재시도해도 중복 위험 없음)"""
    submit_env.store["key"] = _saved_before_create()

    with pytest.raises(RuntimeError, match="openai list down"):
        _submit({"uos-0": {"n": "a"}})

    assert failing_list == [100]
    assert submit_env.uploaded == []
    assert submit_env.created == []
    assert submit_env.store["key"] == _saved_before_create()


# ---------- 배치 목록 반영 지연 ----------


def _hide_new_batches_until_wait(submit_env, monkeypatch, sleeps):
    """새로 만든 배치가 목록 반영 대기 전에는 목록에 보이지 않도록 만듦"""
    hidden = []
    original_create = batch_jobs.client.batches.create

    async def create(**kwargs):
        batch = await original_create(**kwargs)
        submit_env.listed.remove(batch)
        hidden.append(batch)
        return batch

    async def wait_then_show(seconds):
        sleeps.append(seconds)
        submit_env.listed[:0] = hidden

    monkeypatch.setattr(batch_jobs.client.batches, "create", create)
    monkeypatch.setattr(batch_jobs, "_sleep", wait_then_show)


def test_submit_retry_waits_for_batch_list_visibility(submit_env, monkeypatch, sleeps):
    """생성 직후 재시도되면 목록에 아직 안 보이는 배치를 기다렸다가 찾음 (중복 생성 방지)"""
    _hide_new_batches_until_wait(submit_env, monkeypatch, sleeps)
    submit_env.fail_saves = {2}
    with pytest.raises(RuntimeError, match="s3 down"):
        _submit({"uos-0": {"n": "a"}})
    assert submit_env.store["key"]["batch_create_started_at"]

    batch_id, _ = _submit({"uos-0": {"n": "a"}})

    assert batch_id == "batch-1"
    assert len(submit_env.created) == 1
    [waited] = sleeps
    limit = batch_jobs.BATCH_LIST_VISIBILITY_DELAY.total_seconds()
    assert limit - 5 < waited <= limit
    # batch_id를 기록하면 생성 시도 시각은 필요 없으므로 지움
    assert "batch_create_started_at" not in submit_env.store["key"]


def test_submit_does_not_wait_after_visibility_delay(submit_env, sleeps):
    """생성 시도 후 충분히 지났으면 기다리지 않고 바로 조회"""
    started_at = datetime.now(timezone.utc) - batch_jobs.BATCH_LIST_VISIBILITY_DELAY
    submit_env.store["key"] = {
        **_saved_before_create(),
        "batch_create_started_at": started_at.isoformat(),
    }

    batch_id, _ = _submit({"uos-0": {"n": "a"}})

    assert sleeps == []
    assert batch_id == "batch-1"  # 목록에 없으므로 이전 생성은 실패한 것으로 보고 새로 제출


def test_successful_submit_leaves_no_create_marker(submit_env, sleeps):
    _submit({"uos-0": {"n": "a"}})

    assert submit_env.store["key"]["batch_id"] == "batch-1"
    assert "batch_create_started_at" not in submit_env.store["key"]
    assert sleeps == []


def test_resubmit_retry_waits_for_batch_list_visibility(resubmit_env, monkeypatch, sleeps):
    """재제출 직후 재시도돼도 목록에 늦게 반영되는 재제출 배치를 기다렸다가 찾음"""
    hidden = []
    original_create = batch_jobs.client.batches.create

    async def create(**kwargs):
        batch = await original_create(**kwargs)
        resubmit_env.listed.remove(batch)
        hidden.append(batch)
        return batch

    async def wait_then_show(seconds):
        sleeps.append(seconds)
        resubmit_env.listed[:0] = hidden

    monkeypatch.setattr(batch_jobs.client.batches, "create", create)
    monkeypatch.setattr(batch_jobs, "_sleep", wait_then_show)
    resubmit_env.fail_saves = {2}
    batch_doc = {"input_file_id": "file-1", "batch_id": "batch-old", "contexts": {}}

    with pytest.raises(RuntimeError, match="s3 down"):
        _resubmit(batch_doc)
    new_id = _resubmit(dict(resubmit_env.saved["key"]))

    assert new_id == "batch-new-1"
    assert len(resubmit_env.created) == 1
    assert len(sleeps) == 1
    assert "batch_create_started_at" not in resubmit_env.saved["key"]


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

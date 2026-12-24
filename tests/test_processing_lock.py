"""S3 조건부 쓰기 기반 처리 잠금 (storage/processing_lock.py)"""

from datetime import datetime, timedelta
import io
import json

from botocore.exceptions import ClientError
import pytest

from config.settings import settings
from storage import processing_lock

CONTEXT_KEY = "batch_contexts/20261129T1200.json"
LOCK_KEY = "batch_contexts/20261129T1200.lock"


def _client_error(code: str) -> ClientError:
    return ClientError({"Error": {"Code": code}}, "PutObject")


class FakeS3:
    """S3 조건부 쓰기(IfNoneMatch, IfMatch)와 ETag만 흉내 낸 메모리 저장소"""

    def __init__(self):
        self.objects: dict[str, tuple[bytes, str]] = {}
        self.version = 0
        # 잠금 확인(get_object) 직후 다른 실행이 끼어드는 상황을 재현하기 위한 훅
        self.after_get = None

    def put_object(self, Bucket, Key, Body, ContentType, IfNoneMatch=None, IfMatch=None):
        current = self.objects.get(Key)
        if IfNoneMatch == "*" and current is not None:
            raise _client_error("PreconditionFailed")
        if IfMatch is not None and current is None:
            raise _client_error("NoSuchKey")  # 실제 S3도 대상이 없으면 412가 아닌 404
        if IfMatch is not None and current[1] != IfMatch:
            raise _client_error("PreconditionFailed")
        self.version += 1
        self.objects[Key] = (Body, f'"etag-{self.version}"')

    def get_object(self, Bucket, Key):
        if Key not in self.objects:
            raise _client_error("NoSuchKey")
        body, etag = self.objects[Key]
        if self.after_get:
            self.after_get()
        return {"Body": io.BytesIO(body), "ETag": etag}

    def delete_object(self, Bucket, Key):
        self.objects.pop(Key, None)

    def expires_at(self, key: str = LOCK_KEY) -> datetime:
        return datetime.fromisoformat(json.loads(self.objects[key][0])["expires_at"])


@pytest.fixture
def s3(monkeypatch):
    fake = FakeS3()
    monkeypatch.setattr(processing_lock, "_s3", fake)
    return fake


def _now() -> datetime:
    return datetime.now(settings.TIMEZONE)


def test_only_one_acquires_until_released(s3):
    expires_at = _now() + timedelta(minutes=5)

    assert processing_lock.acquire_processing_lock(CONTEXT_KEY, expires_at) is True
    assert s3.expires_at() == expires_at
    # 중복 웹훅: 잠금이 살아 있으면 잡지 못함
    assert processing_lock.acquire_processing_lock(CONTEXT_KEY, expires_at) is False

    processing_lock.release_processing_lock(CONTEXT_KEY)
    assert LOCK_KEY not in s3.objects
    assert processing_lock.acquire_processing_lock(CONTEXT_KEY, expires_at) is True


def test_locks_are_per_context(s3):
    expires_at = _now() + timedelta(minutes=5)
    image_key = "batch_contexts/20261129T1200_image.json"

    assert processing_lock.acquire_processing_lock(CONTEXT_KEY, expires_at) is True
    assert processing_lock.acquire_processing_lock(image_key, expires_at) is True


def test_expired_lock_is_taken_over(s3):
    """잠금을 풀지 못하고 죽은 실행(제한시간 초과 등)의 잠금은 만료 후 넘겨받음"""
    processing_lock.acquire_processing_lock(CONTEXT_KEY, _now() - timedelta(seconds=1))
    new_expires_at = _now() + timedelta(minutes=5)

    assert processing_lock.acquire_processing_lock(CONTEXT_KEY, new_expires_at) is True
    assert s3.expires_at() == new_expires_at


@pytest.mark.parametrize(
    "body",
    [b"not json", b"{}", b'{"expires_at": "2026-12-24T12:00:00"}'],
)
def test_corrupt_lock_is_taken_over(s3, body):
    """형식이 깨진 잠금 때문에 처리가 영영 막히지 않도록 만료된 것으로 봄"""
    s3.objects[LOCK_KEY] = (body, '"etag-old"')

    assert processing_lock.acquire_processing_lock(
        CONTEXT_KEY, _now() + timedelta(minutes=5)
    ) is True


def test_only_one_takes_over_expired_lock(s3):
    """만료 잠금을 확인한 사이 다른 실행이 먼저 넘겨받으면 ETag가 달라져 실패"""
    processing_lock.acquire_processing_lock(CONTEXT_KEY, _now() - timedelta(seconds=1))
    other_expires_at = _now() + timedelta(minutes=10)

    def other_takes_over():
        s3.after_get = None
        s3.put_object(
            Bucket="b",
            Key=LOCK_KEY,
            Body=json.dumps({"expires_at": other_expires_at.isoformat()}).encode(),
            ContentType="application/json",
        )

    s3.after_get = other_takes_over

    assert processing_lock.acquire_processing_lock(
        CONTEXT_KEY, _now() + timedelta(minutes=5)
    ) is False
    assert s3.expires_at() == other_expires_at


def test_acquires_when_expired_lock_deleted_during_takeover(s3):
    """만료 잠금을 확인한 사이 잠금이 삭제되면(IfMatch → NoSuchKey) 새로 생성"""
    processing_lock.acquire_processing_lock(CONTEXT_KEY, _now() - timedelta(seconds=1))
    s3.after_get = lambda: s3.delete_object(Bucket="b", Key=LOCK_KEY)
    new_expires_at = _now() + timedelta(minutes=5)

    assert processing_lock.acquire_processing_lock(CONTEXT_KEY, new_expires_at) is True
    assert s3.expires_at() == new_expires_at


def test_only_one_acquires_after_expired_lock_deleted_during_takeover(s3, monkeypatch):
    """넘겨받는 중 잠금이 삭제되고 다른 실행이 먼저 새 잠금을 만들면 실패"""
    processing_lock.acquire_processing_lock(CONTEXT_KEY, _now() - timedelta(seconds=1))
    s3.after_get = lambda: s3.delete_object(Bucket="b", Key=LOCK_KEY)
    other_expires_at = _now() + timedelta(minutes=10)
    original_put = s3.put_object

    def put_object(**kwargs):
        try:
            original_put(**kwargs)
        except ClientError as exc:
            if exc.response["Error"]["Code"] == "NoSuchKey":
                # 404 응답 직후 다른 실행이 새 잠금을 생성
                original_put(
                    Bucket="b",
                    Key=LOCK_KEY,
                    Body=json.dumps(
                        {"expires_at": other_expires_at.isoformat()}
                    ).encode(),
                    ContentType="application/json",
                )
            raise

    monkeypatch.setattr(s3, "put_object", put_object)

    assert processing_lock.acquire_processing_lock(
        CONTEXT_KEY, _now() + timedelta(minutes=5)
    ) is False
    assert s3.expires_at() == other_expires_at


def test_retries_when_lock_released_while_checking(s3, monkeypatch):
    """잠금 생성이 실패한 뒤 확인하기 전에 잠금이 풀렸으면 한 번 더 시도"""
    attempts = []
    original_put = s3.put_object

    def put_object(**kwargs):
        attempts.append(kwargs.get("IfNoneMatch"))
        if len(attempts) == 1:
            raise _client_error("PreconditionFailed")
        original_put(**kwargs)

    monkeypatch.setattr(s3, "put_object", put_object)

    assert processing_lock.acquire_processing_lock(
        CONTEXT_KEY, _now() + timedelta(minutes=5)
    ) is True
    assert attempts == ["*", "*"]


def test_concurrent_conditional_write_conflict_means_held(s3, monkeypatch):
    """S3가 동시 조건부 쓰기 충돌(409)을 반환하면 다른 실행이 잡은 것으로 봄"""
    processing_lock.acquire_processing_lock(CONTEXT_KEY, _now() + timedelta(minutes=5))

    def conflict(**kwargs):
        raise _client_error("ConditionalRequestConflict")

    monkeypatch.setattr(s3, "put_object", conflict)

    assert processing_lock.acquire_processing_lock(
        CONTEXT_KEY, _now() + timedelta(minutes=5)
    ) is False


def test_other_s3_errors_propagate(s3, monkeypatch):
    """권한 오류 등은 잠금 경합이 아니므로 예외 전파 (→ Lambda 재시도)"""

    def denied(**kwargs):
        raise _client_error("AccessDenied")

    monkeypatch.setattr(s3, "put_object", denied)

    with pytest.raises(ClientError):
        processing_lock.acquire_processing_lock(
            CONTEXT_KEY, _now() + timedelta(minutes=5)
        )

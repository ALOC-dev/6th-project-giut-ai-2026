"""같은 배치 컨텍스트를 두 실행이 동시에 처리하지 않도록 잡는 S3 처리 잠금

웹훅 중복 수신(OpenAI 재전송, Lambda 비동기 호출 중복)으로 같은 배치가 동시에 처리되면
둘 다 처리 완료 기록 전 상태를 읽어 이미지 배치 제출·재제출을 한 번씩 하게 되므로,
컨텍스트 문서마다 잠금 객체({컨텍스트 키}.lock)를 조건부 쓰기로 하나만 만들 수 있게 함

- 잡기: IfNoneMatch="*"로 잠금 객체가 없을 때만 생성 (S3가 원자적으로 하나만 성공시킴)
- 만료: 잠금에 잡은 실행의 Lambda 종료 시각(expires_at)을 기록해, 실행이 제한시간 초과 등으로
  잠금을 풀지 못하고 죽어도 그 시각 이후의 재시도는 잠금을 넘겨받음 (IfMatch=ETag로 하나만 성공)
- 풀기: 처리가 끝나면(실패 포함) 삭제. 만료 시각까지는 잡은 실행만 살아 있으므로 소유 확인 없이 삭제

필요한 권한: Lambda 실행 역할에 컨텍스트 버킷(BATCH_CONTEXT_S3_PREFIX 아래)의
s3:PutObject, s3:GetObject, s3:DeleteObject
"""

from datetime import datetime
import json
import logging

from botocore.exceptions import ClientError

from config.settings import settings
from storage.s3 import s3_client as _s3

logger = logging.getLogger(__name__)

# 조건부 쓰기가 다른 요청과 겹쳐 실패한 경우 (412: 조건 불일치, 409: 동시 조건부 쓰기 충돌)
_CONDITION_FAILED_CODES = ("PreconditionFailed", "ConditionalRequestConflict")


def processing_lock_key(context_s3_key: str) -> str:
    return context_s3_key.removesuffix(".json") + ".lock"


def _error_code(exc: ClientError) -> str:
    return exc.response.get("Error", {}).get("Code", "")


def _put_lock(key: str, expires_at: datetime, **condition) -> bool:
    """조건부로 잠금 객체를 씀. 조건이 맞지 않아(다른 실행이 먼저 씀) 실패하면 False"""
    try:
        _s3.put_object(
            Bucket=settings.BATCH_CONTEXT_S3_BUCKET,
            Key=key,
            Body=json.dumps({"expires_at": expires_at.isoformat()}).encode("utf-8"),
            ContentType="application/json",
            **condition,
        )
        return True
    except ClientError as exc:
        if _error_code(exc) in _CONDITION_FAILED_CODES:
            return False
        raise


def _held_until(body: bytes) -> datetime | None:
    """잠금 만료 시각 (형식이 깨졌으면 None → 만료된 것으로 보고 넘겨받음)"""
    try:
        expires_at = datetime.fromisoformat(json.loads(body)["expires_at"])
    except (ValueError, KeyError, TypeError):
        return None
    return expires_at if expires_at.utcoffset() is not None else None


def acquire_processing_lock(context_s3_key: str, expires_at: datetime) -> bool:
    """컨텍스트 처리 잠금을 잡으면 True, 다른 실행이 처리 중이면 False

    expires_at: 이 실행이 확실히 끝나 있을 시각 (Lambda 제한시간 기준, 시간대 포함)
    """
    key = processing_lock_key(context_s3_key)
    if _put_lock(key, expires_at, IfNoneMatch="*"):
        return True

    try:
        response = _s3.get_object(Bucket=settings.BATCH_CONTEXT_S3_BUCKET, Key=key)
    except ClientError as exc:
        if _error_code(exc) != "NoSuchKey":
            raise
        # 확인하는 사이 잠금이 풀린 경우 한 번 더 시도
        return _put_lock(key, expires_at, IfNoneMatch="*")

    held_until = _held_until(response["Body"].read())
    if held_until is not None and held_until > datetime.now(settings.TIMEZONE):
        return False

    logger.warning(
        "만료된 처리 잠금 넘겨받음 (이전 실행이 잠금을 풀지 못하고 종료됨, 만료 %s): %s",
        held_until,
        key,
    )
    try:
        # 같은 만료 잠금을 여러 실행이 넘겨받으려 해도 ETag가 바뀌므로 하나만 성공
        return _put_lock(key, expires_at, IfMatch=response["ETag"])
    except ClientError as exc:
        if _error_code(exc) != "NoSuchKey":
            raise
        # 넘겨받는 사이 잠금이 삭제된 경우(IfMatch 대상이 없으면 S3가 404 반환) 새로 생성 시도
        return _put_lock(key, expires_at, IfNoneMatch="*")


def release_processing_lock(context_s3_key: str) -> None:
    _s3.delete_object(
        Bucket=settings.BATCH_CONTEXT_S3_BUCKET,
        Key=processing_lock_key(context_s3_key),
    )

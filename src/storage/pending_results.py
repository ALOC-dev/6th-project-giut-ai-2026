"""다음 단계(이미지, base64 재시도)가 남은 수집의 처리 결과를 S3에 모아 둠

백엔드 전송은 단계마다 하지만 결과 메일은 마지막 단계에서 합쳐 한 번만 보내기 위한 것
객체 키: {BATCH_CONTEXT_S3_PREFIX}/pending_results/{해당 단계의 컨텍스트 파일 이름}
단계마다 객체를 따로 두므로 거의 동시에 끝나도 서로의 결과를 덮어쓰지 않음
메일에 담아 보내면 삭제 (읽지 못해 담지 못한 결과는 남김)
"""

import logging

from config.settings import settings
from storage.batch_context import load_batch_context_if_exists, save_batch_context
from storage.s3 import s3_client as _s3

logger = logging.getLogger(__name__)


def _pending_result_key(context_key: str) -> str:
    name = context_key.rsplit("/", maxsplit=1)[-1]
    return f"{settings.BATCH_CONTEXT_S3_PREFIX}/pending_results/{name}"


def save_pending_result(context_key: str, stage: dict) -> None:
    save_batch_context(_pending_result_key(context_key), stage)


def load_pending_result(context_key: str) -> dict | None:
    """보관한 단계 결과 (없으면 None)"""
    return load_batch_context_if_exists(_pending_result_key(context_key))


def clear_pending_result(context_key: str) -> None:
    """메일을 보낸 결과 삭제 (삭제 실패는 로그만 남김)"""
    try:
        _s3.delete_object(
            Bucket=settings.BATCH_CONTEXT_S3_BUCKET,
            Key=_pending_result_key(context_key),
        )
    except Exception:
        logger.exception("보관한 처리 결과 삭제 실패: %s", context_key)

"""다음 단계(이미지, base64 재시도)가 남은 수집의 처리 결과를 S3에 모아 둠

백엔드 전송은 단계마다 하지만 결과 메일은 마지막 단계에서 합쳐 한 번만 보내기 위한 것
객체 키: {BATCH_CONTEXT_S3_PREFIX}/pending_results/{텍스트 컨텍스트 파일 이름}
메일을 보내면 삭제
"""

import logging

from config.settings import settings
from storage.batch_context import load_batch_context_if_exists, save_batch_context
from storage.s3 import s3_client as _s3

logger = logging.getLogger(__name__)


def _pending_results_key(text_context_key: str) -> str:
    name = text_context_key.rsplit("/", maxsplit=1)[-1]
    return f"{settings.BATCH_CONTEXT_S3_PREFIX}/pending_results/{name}"


def save_pending_results(text_context_key: str, stages: list[dict]) -> None:
    save_batch_context(_pending_results_key(text_context_key), {"stages": stages})


def load_pending_results(text_context_key: str) -> list[dict]:
    """앞 단계들의 결과 (없으면 빈 목록)"""
    doc = load_batch_context_if_exists(_pending_results_key(text_context_key))
    return (doc or {}).get("stages", [])


def clear_pending_results(text_context_key: str) -> None:
    """메일을 보낸 결과 삭제 (삭제 실패는 로그만 남김)"""
    try:
        _s3.delete_object(
            Bucket=settings.BATCH_CONTEXT_S3_BUCKET,
            Key=_pending_results_key(text_context_key),
        )
    except Exception:
        logger.exception("보관한 처리 결과 삭제 실패: %s", text_context_key)

"""완료 웹훅으로 받은 배치를 종류(text/image)에 맞는 결과 처리 단계로 넘김

완료되지 못하고 종료된 배치(failed, expired, cancelled)는 재제출하거나 포기 처리
"""

import asyncio
from datetime import datetime, timedelta
import logging
from typing import Any

from common.types import BatchRequestType
from config.settings import settings
from llm.openai_client import client
from services.batch.jobs import resubmit_batch
from services.batch.output import iter_output_lines, log_batch_usage
from services.pipeline.finalize import annotate_exception
from services.pipeline.image_stage import process_image_batch_results
from services.pipeline.text_stage import process_text_batch_results
from storage.batch_context import load_batch_context, save_batch_context
from storage.processing_lock import acquire_processing_lock, release_processing_lock

logger = logging.getLogger(__name__)

# Lambda 제한시간 설정 가능 최댓값 (실행 종료 시각을 알 수 없을 때 처리 잠금 만료 기준)
LAMBDA_MAX_TIMEOUT = timedelta(minutes=15)

# 더 이상 진행되지 않는 실패 상태 (expired는 일부 요청 결과가 있을 수 있음)
_TERMINAL_FAILURE_STATUSES = ("failed", "expired", "cancelled")
# 완료되지 못한 배치를 같은 입력 파일로 다시 제출하는 최대 횟수
MAX_RESUBMITS = 1

_PROCESSORS = {
    "text": process_text_batch_results,
    "image": process_image_batch_results,
}


class BatchLockedError(RuntimeError):
    """다른 실행이 같은 배치 컨텍스트를 처리 중이라 처리하지 못함 (Lambda 재시도 대상)"""


async def process_completed_batch(
    batch_id: str,
    request_type: BatchRequestType,
    lock_expires_at: datetime | None = None,
) -> dict | None:
    """웹훅 라우트(/text, /images)에서 받은 배치 id를 종류에 맞는 결과 처리 함수로 실행

    웹훅은 프로젝트의 모든 배치 이벤트를 모든 엔드포인트로 보내므로,
    배치 metadata의 request_type이 이 라우트의 종류와 다르면 처리하지 않고 None 반환
    (request_type이 없는 배치는 이전에 제출된 텍스트 배치로 간주)

    완료되지 않고 종료된 배치(failed, expired, cancelled)는 _handle_unfinished_batch에서 처리

    lock_expires_at: 처리 잠금 만료 시각 = 이 Lambda 실행의 종료 시각
        (없으면 Lambda 최대 제한시간 기준)

    다른 실행이 처리 중이면 BatchLockedError 발생
    """
    batch = await client.batches.retrieve(batch_id)
    metadata = batch.metadata or {}
    batch_type = metadata.get("request_type", "text")
    if batch_type != request_type:
        logger.debug("다른 종류의 배치 무시: %s (%s)", batch_id, batch_type)
        return None

    if batch.status not in ("completed", *_TERMINAL_FAILURE_STATUSES):
        logger.info(
            "진행 중인 %s 배치 무시: %s (%s)", request_type, batch_id, batch.status
        )
        return None

    context_s3_key = metadata.get("context_s3_key")
    if not context_s3_key:
        raise RuntimeError(f"배치 metadata에 context_s3_key가 없음: {batch_id}")

    # 웹훅이 동시에 중복 수신되면 하나만 처리. 나머지는 정상 종료하지 않고 예외를 내
    # Lambda 비동기 재시도에 맡김 (잠금을 잡은 실행이 끝내 실패해도 배치가 유실되지 않도록.
    # 그 실행이 성공했다면 재시도는 이미 처리된 컨텍스트로 보고 건너뜀)
    if lock_expires_at is None:
        lock_expires_at = datetime.now(settings.TIMEZONE) + LAMBDA_MAX_TIMEOUT
    acquired = await asyncio.to_thread(
        acquire_processing_lock, context_s3_key, lock_expires_at
    )
    if not acquired:
        raise BatchLockedError(
            f"다른 실행이 처리 중인 {request_type} 배치 컨텍스트, 재시도 필요: "
            f"{context_s3_key} ({batch_id})"
        )
    try:
        return await _process_batch(batch, request_type, context_s3_key)
    except Exception as exc:
        # 최종 실패 시 어느 단계의 실패인지 알림에서 알 수 있도록 표시 (services.notification)
        annotate_exception(exc, context_s3_key=context_s3_key)
        raise
    finally:
        try:
            await asyncio.to_thread(release_processing_lock, context_s3_key)
        except Exception:
            # 처리 결과(또는 원래 예외)를 가리지 않도록 로그만 남김 (잠금은 만료 후 넘겨받을 수 있음)
            logger.exception("처리 잠금 해제 실패: %s", context_s3_key)


async def _process_batch(
    batch, request_type: BatchRequestType, context_s3_key: str
) -> dict | None:
    """처리 잠금을 잡은 상태에서 배치 결과 파일을 받아 종류별 처리 함수로 넘김"""
    lines: list[dict[str, Any]] = []
    for file_id in (batch.output_file_id, batch.error_file_id):
        if file_id:
            content = await client.files.content(file_id)
            lines.extend(iter_output_lines(content.text))

    if batch.status != "completed":
        return await _handle_unfinished_batch(
            batch, request_type, context_s3_key, lines
        )
    return await _PROCESSORS[request_type](lines, context_s3_key, batch.created_at)


async def _handle_unfinished_batch(
    batch, request_type: BatchRequestType, context_s3_key: str, lines: list[dict]
) -> dict | None:
    """완료되지 못하고 종료된 배치(failed, expired, cancelled) 처리

    - MAX_RESUBMITS회까지는 같은 입력 파일로 재제출 (expired의 일부 결과는 버리고 전체 재요청)
    - 재제출 횟수 초과 시
        텍스트: 포기 (수집 상태가 갱신되지 않아 다음 수집에서 같은 게시물부터 재시도)
        이미지: 받은 결과만 반영하고 나머지는 텍스트 단계 값으로 전송
    - 버려지는 일부 결과도 토큰은 과금되므로 사용량 로그는 기록
    """
    logger.error("완료되지 않은 %s 배치: %s (%s)", request_type, batch.id, batch.status)
    batch_doc = await asyncio.to_thread(load_batch_context, context_s3_key)
    if batch_doc.get("processed_at") or batch_doc.get("abandoned_at"):
        logger.info(
            "이미 처리가 끝난 %s 배치 컨텍스트: %s", request_type, context_s3_key
        )
        return {"skipped": "already_processed", "context_s3_key": context_s3_key}
    if batch_doc.get("batch_id") not in (None, batch.id):
        # 웹훅 중복 수신: 이미 재제출해 문서의 batch_id가 새 배치로 바뀐 경우
        logger.info("이미 재제출된 %s 배치 이벤트 무시: %s", request_type, batch.id)
        return {"skipped": "already_resubmitted", "context_s3_key": context_s3_key}
    page_contexts = batch_doc.get("contexts", {})

    if batch_doc.get("resubmit_count", 0) < MAX_RESUBMITS:
        new_batch_id = await resubmit_batch(
            request_type,
            context_s3_key,
            batch_doc,
            batch.id,
            batch.status,
            batch.created_at,
        )
        log_batch_usage(lines, page_contexts, request_type, batch.id, batch.created_at)
        return {
            "resubmitted": new_batch_id,
            "previous_batch_id": batch.id,
            "status": batch.status,
            "context_s3_key": context_s3_key,
        }

    if request_type == "image":
        logger.error(
            "이미지 배치 재제출 횟수 초과, 텍스트 단계 값으로 전송: %s", context_s3_key
        )
        return await _PROCESSORS["image"](lines, context_s3_key, batch.created_at)

    logger.error(
        "텍스트 배치 재제출 횟수 초과, 처리 포기 (페이지 %d건): %s",
        len(page_contexts),
        context_s3_key,
    )
    batch_doc["abandoned_at"] = datetime.now(settings.TIMEZONE)
    await asyncio.to_thread(save_batch_context, context_s3_key, batch_doc)
    log_batch_usage(lines, page_contexts, request_type, batch.id, batch.created_at)
    return {
        "abandoned": batch.id,
        "failures": [
            context.get("source_url") or custom_id
            for custom_id, context in page_contexts.items()
        ],
        "status": batch.status,
        "context_s3_key": context_s3_key,
    }

"""OpenAI 배치 생성·재제출과 S3 컨텍스트 문서 저장

- 정기 수집(pipeline.collection)과 결과 처리(pipeline.text_stage, image_stage, dispatcher)가 함께 사용
- 결과 처리에 필요한 페이지 정보는 custom_id별로 S3 컨텍스트 문서에 저장
- S3 키는 배치 metadata의 context_s3_key에 기록
"""

import asyncio
from datetime import datetime
import json
import logging

from common.types import BatchRequestType
from llm.batch_webhooks import ensure_batch_webhook
from llm.openai_client import client
from services.batch.request_lines import BATCH_ENDPOINT
from storage.batch_context import (
    base64_retry_context_key,
    image_batch_context_key,
    save_batch_context,
)

logger = logging.getLogger(__name__)

BATCH_COMPLETION_WINDOW = "24h"


def _iso(value: datetime | str | None) -> str:
    return value.isoformat() if isinstance(value, datetime) else str(value)


async def _delete_file_quietly(file_id: str) -> None:
    """배치 생성에 실패한 입력 파일 정리 (실패해도 원래 예외를 가리지 않도록 로그만 남김)"""
    try:
        await client.files.delete(file_id)
    except Exception:
        logger.exception("입력 파일 삭제 실패: %s", file_id)


async def _create_batch(
    request_type: BatchRequestType,
    input_file_id: str,
    context_s3_key: str,
    document: dict,
    resubmit_of: str | None = None,
):
    """업로드된 입력 파일로 배치 생성 (웹훅 엔드포인트 등록 확인 포함)"""
    await ensure_batch_webhook(request_type)
    metadata = {
        # 웹훅은 모든 배치 이벤트를 받으므로 수신 측에서 이 값으로 종류를 구분
        "request_type": request_type,
        "window_start": _iso(document.get("window_start")),
        "window_end": _iso(document.get("window_end")),
        "context_s3_key": context_s3_key,
    }
    if resubmit_of:
        # 재제출 배치 표시: 재시도 시 이미 만든 배치를 찾는 데 사용 (_find_resubmitted_batch)
        metadata["resubmit_of"] = resubmit_of
    return await client.batches.create(
        input_file_id=input_file_id,
        endpoint=BATCH_ENDPOINT,
        completion_window=BATCH_COMPLETION_WINDOW,
        metadata=metadata,
    )


async def _find_resubmitted_batch(
    context_s3_key: str, failed_batch_id: str, failed_created_at: int
):
    """failed_batch_id를 재제출해 이미 만든 배치 조회 (없으면 None)

    배치 목록은 최신순이므로 실패한 배치보다 먼저 만들어진 배치가 나오면 조회 중단
    """
    async for batch in client.batches.list(limit=100):
        if batch.created_at < failed_created_at:
            break
        metadata = batch.metadata or {}
        if (
            metadata.get("resubmit_of") == failed_batch_id
            and metadata.get("context_s3_key") == context_s3_key
        ):
            return batch
    return None


async def resubmit_batch(
    request_type: BatchRequestType,
    context_s3_key: str,
    document: dict,
    failed_batch_id: str,
    failed_status: str,
    failed_created_at: int,
) -> str:
    """완료되지 못한 배치를 같은 입력 파일로 다시 제출

    - 본문 재수집 없이 컨텍스트 문서와 OpenAI 입력 파일(input_file_id)을 그대로 재사용
    - 문서의 batch_id를 새 배치로 바꾸고 resubmit_count, previous_batches 기록
    - 이전 실행이 배치 생성 후 컨텍스트 저장에 실패하고 재시도된 경우,
      새로 만들지 않고 그때 만든 배치를 찾아 문서에 기록 (중복 제출 방지)
    반환값: 새 batch_id
    """
    batch = await _find_resubmitted_batch(
        context_s3_key, failed_batch_id, failed_created_at
    )
    if batch:
        logger.warning(
            "%s 배치 %s의 재제출 배치가 이미 있어 재사용: %s",
            request_type,
            failed_batch_id,
            batch.id,
        )
    else:
        batch = await _create_batch(
            request_type,
            document["input_file_id"],
            context_s3_key,
            document,
            resubmit_of=failed_batch_id,
        )
    document.setdefault("previous_batches", []).append(
        {"batch_id": failed_batch_id, "status": failed_status}
    )
    document["batch_id"] = batch.id
    document["resubmit_count"] = document.get("resubmit_count", 0) + 1
    try:
        await asyncio.to_thread(save_batch_context, context_s3_key, document)
    except Exception:
        # 예외를 전파해 Lambda가 재시도하면 위 조회로 이 배치를 찾아 문서만 다시 저장
        logger.exception(
            "%s 배치 재제출 후 컨텍스트 저장 실패: batch_id=%s, context=%s",
            request_type,
            batch.id,
            context_s3_key,
        )
        raise
    logger.warning(
        "%s 배치 재제출: %s (%s) → %s",
        request_type,
        failed_batch_id,
        failed_status,
        batch.id,
    )
    return batch.id


async def submit_batch(
    request_type: BatchRequestType,
    lines: list[dict],
    context_s3_key: str,
    document: dict,
) -> str:
    """요청 줄을 업로드해 배치를 생성하고, 배치 정보를 기록한 컨텍스트 문서를 S3에 저장

    document: window_start, window_end, contexts를 포함한 컨텍스트 문서 (input_file_id, batch_id 기록됨)
    반환값: batch_id
    """
    jsonl = "\n".join(json.dumps(line, ensure_ascii=False) for line in lines)
    input_file = await client.files.create(
        file=(f"{request_type}_extraction_batch.jsonl", jsonl.encode("utf-8")),
        purpose="batch",
    )
    document["input_file_id"] = input_file.id
    try:
        # 배치 완료 전에 결과 처리 단계가 컨텍스트를 읽을 수 있도록 배치 생성 전에 먼저 저장
        await asyncio.to_thread(save_batch_context, context_s3_key, document)

        batch = await _create_batch(
            request_type, input_file.id, context_s3_key, document
        )
    except Exception:
        logger.exception(
            "%s 배치 생성 실패, 입력 파일 삭제 시도: %s", request_type, input_file.id
        )
        await _delete_file_quietly(input_file.id)
        raise

    document["batch_id"] = batch.id
    try:
        await asyncio.to_thread(save_batch_context, context_s3_key, document)
    except Exception:
        # 배치는 이미 생성됨: 결과 처리는 metadata의 context_s3_key로 진행되지만
        # 이 실행을 재시도하면 같은 요청이 다시 제출되므로 추적용으로 batch_id를 남김
        logger.exception(
            "%s 배치 생성 후 컨텍스트 저장 실패: batch_id=%s, context=%s",
            request_type,
            batch.id,
            context_s3_key,
        )
        raise
    logger.info(
        "%s 배치 제출 완료: %s (요청 %d건, 페이지 %d건)",
        request_type,
        batch.id,
        len(lines),
        len(document.get("contexts", {})),
    )
    return batch.id


async def submit_image_batch(
    text_document: dict,
    text_context_key: str,
    image_contexts: dict[str, dict],
    image_lines: list[dict],
) -> tuple[str, str]:
    """텍스트 단계에서 비어 있는 필드를 이미지에서 추출하도록 배치 제출

    S3 컨텍스트 문서({텍스트 컨텍스트 키}_image.json) 구성:
        window_start, window_end: 수집 구간 (텍스트 배치와 동일)
        text_context_key: 짝이 되는 텍스트 배치 컨텍스트 키
        batch_id, input_file_id: 제출한 이미지 배치 정보
        contexts: custom_id별
            fields: 텍스트 단계까지 합쳐진 CompetitionBatchRequest 필드
            keys: 이미지에서 추출을 요청한 비어 있는 필드

    반환값: (batch_id, 이미지 컨텍스트 키)
    """
    context_s3_key = image_batch_context_key(text_context_key)
    document = {
        "window_start": text_document.get("window_start"),
        "window_end": text_document.get("window_end"),
        "text_context_key": text_context_key,
        "batch_id": None,
        "input_file_id": None,
        "contexts": image_contexts,
    }
    batch_id = await submit_batch("image", image_lines, context_s3_key, document)
    return batch_id, context_s3_key


async def submit_base64_image_batch(
    image_document: dict,
    image_context_key: str,
    retry_contexts: dict[str, dict],
    retry_lines: list[dict],
) -> tuple[str, str]:
    """이미지 URL을 가져오지 못한 요청을 base64 이미지로 다시 만들어 이미지 배치로 제출

    S3 컨텍스트 문서({이미지 컨텍스트 키}_b64.json) 구성: 이미지 배치 문서와 같고 아래 항목 추가
        image_context_key: 짝이 되는 이미지 배치 컨텍스트 키
        base64_retry: True (이 배치에서 또 실패하면 재시도하지 않고 텍스트 단계 값으로 전송)

    반환값: (batch_id, base64 재시도 컨텍스트 키)
    """
    context_s3_key = base64_retry_context_key(image_context_key)
    document = {
        "window_start": image_document.get("window_start"),
        "window_end": image_document.get("window_end"),
        "text_context_key": image_document.get("text_context_key"),
        "image_context_key": image_context_key,
        "base64_retry": True,
        "batch_id": None,
        "input_file_id": None,
        "contexts": retry_contexts,
    }
    batch_id = await submit_batch("image", retry_lines, context_s3_key, document)
    return batch_id, context_s3_key

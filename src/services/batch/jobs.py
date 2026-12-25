"""OpenAI 배치 생성·재제출과 S3 컨텍스트 문서 저장

- 정기 수집(pipeline.collection)과 결과 처리(pipeline.text_stage, image_stage, dispatcher)가 함께 사용
- 결과 처리에 필요한 페이지 정보는 custom_id별로 S3 컨텍스트 문서에 저장
- S3 키는 배치 metadata의 context_s3_key에 기록
- 배치 생성 후 컨텍스트 저장이 실패해 재시도되면 같은 배치를 다시 만들지 않도록,
  생성 전에 저장된 문서와 같은 context_s3_key로 이미 만든 배치가 있는지 확인
  (배치 목록 조회(_find_batch)는 문서만으로 판단할 수 없을 때만 사용)
"""

import asyncio
from datetime import datetime, timedelta, timezone
import json
import logging
import time

from common.types import BatchRequestType
from llm.batch_webhooks import ensure_batch_webhook
from llm.openai_client import client
from services.batch.request_lines import BATCH_ENDPOINT
from storage.batch_context import (
    base64_retry_context_key,
    image_batch_context_key,
    load_batch_context_if_exists,
    save_batch_context,
)

logger = logging.getLogger(__name__)

BATCH_COMPLETION_WINDOW = "24h"
# 컨텍스트 문서에 수집 구간이 없을 때 기존 배치를 조회할 범위
_DEFAULT_LOOKUP_WINDOW = timedelta(hours=24)
# 만든 직후의 배치는 배치 목록에 바로 보이지 않을 수 있으므로, 배치 생성을 시도한 지
# 이 시간이 지난 뒤에 조회한 목록만 "이전 실행이 만든 배치 없음"의 근거로 사용
BATCH_LIST_VISIBILITY_DELAY = timedelta(seconds=60)
# 대기 함수 (테스트에서 실제로 기다리지 않도록 교체)
_sleep = asyncio.sleep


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
    batch_doc: dict,
    resubmit_of: str | None = None,
):
    """업로드된 입력 파일로 배치 생성 (웹훅 엔드포인트 등록 확인 포함)"""
    await ensure_batch_webhook(request_type)
    metadata = {
        # 웹훅은 모든 배치 이벤트를 받으므로 수신 측에서 이 값으로 종류를 구분
        "request_type": request_type,
        "window_start": _iso(batch_doc.get("window_start")),
        "window_end": _iso(batch_doc.get("window_end")),
        "context_s3_key": context_s3_key,
    }
    if resubmit_of:
        # 재제출 배치 표시: 같은 문서의 처음 배치와 재제출 배치를 구분 (_find_batch)
        metadata["resubmit_of"] = resubmit_of
    return await client.batches.create(
        input_file_id=input_file_id,
        endpoint=BATCH_ENDPOINT,
        completion_window=BATCH_COMPLETION_WINDOW,
        metadata=metadata,
    )


async def _find_batch(
    context_s3_key: str, created_after: int, resubmit_of: str | None = None
):
    """context_s3_key로 이미 만든 배치 조회 (없으면 None)

    resubmit_of: None이면 처음 제출한 배치, 배치 id면 그 배치를 재제출한 배치를 찾음
    배치 목록은 최신순이므로 created_after(unix 초)보다 먼저 만들어진 배치가 나오면 조회 중단
    """
    async for batch in client.batches.list(limit=100):
        if batch.created_at < created_after:
            break
        metadata = batch.metadata or {}
        if (
            metadata.get("context_s3_key") == context_s3_key
            and metadata.get("resubmit_of") == resubmit_of
        ):
            return batch
    return None


def _aware_datetime(value: datetime | str | None) -> datetime | None:
    """문서에 저장된 시각(datetime 또는 ISO 문자열)을 시간대 있는 datetime으로 (아니면 None)"""
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value)
        except ValueError:
            return None
    if isinstance(value, datetime) and value.utcoffset() is not None:
        return value
    return None


def _lookup_start(batch_doc: dict) -> int:
    """기존 배치 조회 시작 시각(unix 초): 수집 구간 끝 이후에 만든 배치만 같은 구간의 배치"""
    window_end = _aware_datetime(batch_doc.get("window_end"))
    if window_end is not None:
        return int(window_end.timestamp())
    return int(time.time() - _DEFAULT_LOOKUP_WINDOW.total_seconds())


def _mark_create_started(batch_doc: dict) -> None:
    """배치 생성 직전 시각 기록 (생성 전 저장에 포함되어, 재시도 시 목록 반영 대기 기준이 됨)"""
    batch_doc["batch_create_started_at"] = datetime.now(timezone.utc)


async def _wait_for_batch_list(batch_doc: dict) -> None:
    """이전 실행이 배치 생성을 시도한 지 BATCH_LIST_VISIBILITY_DELAY가 지나지 않았으면 남은 시간 대기

    재시도가 바로 이어지면 이전 실행이 방금 만든 배치가 목록에 아직 없어 중복 생성할 수 있음
    (Lambda 비동기 재시도는 보통 1분 이상 뒤에 실행되므로 대부분 기다리지 않음)
    """
    started_at = _aware_datetime(batch_doc.get("batch_create_started_at"))
    if started_at is None:
        return
    remaining = (
        started_at + BATCH_LIST_VISIBILITY_DELAY - datetime.now(timezone.utc)
    ).total_seconds()
    if remaining > 0:
        logger.info("배치 생성 직후라 목록에 반영되길 기다린 뒤 조회: %.1f초", remaining)
        await _sleep(remaining)


async def _previous_batch_id(context_s3_key: str, saved: dict) -> str | None:
    """이전 실행이 저장된 문서(saved)로 만든 배치 id (만들지 못했으면 None)

    - 문서에 batch_id가 있으면 그 배치 (재제출됐으면 재제출 배치)
    - 없으면 배치 생성 직후 저장에 실패했거나 생성 자체가 실패한 경우라 배치 목록에서 조회
      (이 조회가 실패하면 중복 제출 여부를 판단할 수 없으므로 예외 전파 → 재시도)
    """
    if saved.get("batch_id"):
        return saved["batch_id"]
    await _wait_for_batch_list(saved)
    batch = await _find_batch(context_s3_key, _lookup_start(saved))
    return batch.id if batch else None


async def _adopt_existing_batch(
    request_type: BatchRequestType,
    batch_id: str,
    context_s3_key: str,
    batch_doc: dict,
    saved: dict,
) -> str:
    """이전 실행에서 만든 배치를 이어서 사용

    배치 입력과 맞는 것은 배치 생성 전에 저장한 S3 문서(saved)이므로
    (재수집한 batch_doc은 custom_id 대응이 달라졌을 수 있음) S3 문서에 batch_id만 기록하고
    호출 측 batch_doc도 S3 문서 내용으로 교체
    반환값: 문서에 기록된 batch_id (재제출됐으면 재제출 배치)
    """
    if saved.get("batch_id") is None:
        saved["batch_id"] = batch_id
        saved.pop("batch_create_started_at", None)
        await asyncio.to_thread(save_batch_context, context_s3_key, saved)
    logger.warning(
        "%s 배치가 이미 있어 다시 제출하지 않음: %s (context=%s)",
        request_type,
        saved["batch_id"],
        context_s3_key,
    )
    batch_doc.clear()
    batch_doc.update(saved)
    return saved["batch_id"]


async def resubmit_batch(
    request_type: BatchRequestType,
    context_s3_key: str,
    batch_doc: dict,
    failed_batch_id: str,
    failed_status: str,
    failed_created_at: int,
) -> str:
    """완료되지 못한 배치를 같은 입력 파일로 다시 제출

    - 본문 재수집 없이 컨텍스트 문서와 OpenAI 입력 파일(input_file_id)을 그대로 재사용
    - 문서의 batch_id를 새 배치로 바꾸고 resubmit_count, previous_batches 기록
    - 이전 실행이 배치 생성 후 컨텍스트 저장에 실패하고 재시도된 경우,
      새로 만들지 않고 그때 만든 배치를 찾아 문서에 기록 (중복 제출 방지)

    배치 생성 직전에 문서에 pending_resubmit_of(재제출할 배치 id)를 저장하고 완료 후 지움
    - 표시가 없으면: 이전 실행이 재제출 배치를 만들었을 수 없어 배치 목록 조회 없이 생성
    - 표시가 있으면: 만들었는지 알 수 없어 배치 목록에서 조회 (조회 실패 시 예외 → 재시도)
    반환값: 새 batch_id
    """
    batch = None
    if batch_doc.get("pending_resubmit_of") == failed_batch_id:
        await _wait_for_batch_list(batch_doc)
        batch = await _find_batch(
            context_s3_key, failed_created_at, resubmit_of=failed_batch_id
        )
    if batch:
        logger.warning(
            "%s 배치 %s의 재제출 배치가 이미 있어 재사용: %s",
            request_type,
            failed_batch_id,
            batch.id,
        )
    else:
        # 생성 후 저장이 실패해 재시도될 때 목록 조회가 필요함을 알 수 있도록 생성 전에 표시
        # (이 저장이 실패하면 배치를 만들기 전에 예외 전파)
        batch_doc["pending_resubmit_of"] = failed_batch_id
        _mark_create_started(batch_doc)
        await asyncio.to_thread(save_batch_context, context_s3_key, batch_doc)
        batch = await _create_batch(
            request_type,
            batch_doc["input_file_id"],
            context_s3_key,
            batch_doc,
            resubmit_of=failed_batch_id,
        )
    batch_doc.setdefault("previous_batches", []).append(
        {"batch_id": failed_batch_id, "status": failed_status}
    )
    batch_doc["batch_id"] = batch.id
    batch_doc["resubmit_count"] = batch_doc.get("resubmit_count", 0) + 1
    batch_doc.pop("pending_resubmit_of", None)
    batch_doc.pop("batch_create_started_at", None)
    try:
        await asyncio.to_thread(save_batch_context, context_s3_key, batch_doc)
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
    batch_doc: dict,
) -> str:
    """요청 줄을 업로드해 배치를 생성하고, 배치 정보를 기록한 컨텍스트 문서를 S3에 저장

    batch_doc: window_start, window_end, contexts를 포함한 컨텍스트 문서 (input_file_id, batch_id 기록됨)
    이 문서로 이미 만든 배치가 있으면(이전 실행이 생성 후 저장에 실패하고 재시도된 경우)
    새로 제출하지 않고 그 배치를 사용 (_adopt_existing_batch)

    이전 실행의 배치 생성은 반드시 S3 문서 저장 뒤에 일어나므로
    - S3 문서가 없으면: 만든 배치가 있을 수 없어 배치 목록 조회 없이 바로 제출
    - S3 문서에 batch_id가 있으면: 그 배치를 사용
    - S3 문서에 batch_id가 없으면: 배치 목록에서 조회 (이 경우만 목록 조회 실패 시 예외)
    반환값: batch_id
    """
    saved = await asyncio.to_thread(load_batch_context_if_exists, context_s3_key)
    if saved is not None:
        previous_batch_id = await _previous_batch_id(context_s3_key, saved)
        if previous_batch_id:
            return await _adopt_existing_batch(
                request_type, previous_batch_id, context_s3_key, batch_doc, saved
            )

    jsonl = "\n".join(json.dumps(line, ensure_ascii=False) for line in lines)
    input_file = await client.files.create(
        file=(f"{request_type}_extraction_batch.jsonl", jsonl.encode("utf-8")),
        purpose="batch",
    )
    batch_doc["input_file_id"] = input_file.id
    _mark_create_started(batch_doc)
    try:
        # 배치 완료 전에 결과 처리 단계가 컨텍스트를 읽을 수 있도록 배치 생성 전에 먼저 저장
        await asyncio.to_thread(save_batch_context, context_s3_key, batch_doc)

        batch = await _create_batch(
            request_type, input_file.id, context_s3_key, batch_doc
        )
    except Exception:
        logger.exception(
            "%s 배치 생성 실패, 입력 파일 삭제 시도: %s", request_type, input_file.id
        )
        await _delete_file_quietly(input_file.id)
        raise

    batch_doc["batch_id"] = batch.id
    batch_doc.pop("batch_create_started_at", None)
    try:
        await asyncio.to_thread(save_batch_context, context_s3_key, batch_doc)
    except Exception:
        # 배치는 이미 생성됨: 예외를 전파해 재시도되면 _find_batch로 이 배치를 찾아 문서만 다시 저장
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
        len(batch_doc.get("contexts", {})),
    )
    return batch.id


async def submit_image_batch(
    text_batch_doc: dict,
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
            reference_date: 연도 없는 날짜를 해석하는 기준일 (텍스트 단계와 같은 값)

    반환값: (batch_id, 이미지 컨텍스트 키)
    """
    context_s3_key = image_batch_context_key(text_context_key)
    batch_doc = {
        "window_start": text_batch_doc.get("window_start"),
        "window_end": text_batch_doc.get("window_end"),
        "text_context_key": text_context_key,
        "batch_id": None,
        "input_file_id": None,
        "contexts": image_contexts,
    }
    batch_id = await submit_batch("image", image_lines, context_s3_key, batch_doc)
    return batch_id, context_s3_key


async def submit_base64_image_batch(
    image_batch_doc: dict,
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
    batch_doc = {
        "window_start": image_batch_doc.get("window_start"),
        "window_end": image_batch_doc.get("window_end"),
        "text_context_key": image_batch_doc.get("text_context_key"),
        "image_context_key": image_context_key,
        "base64_retry": True,
        "batch_id": None,
        "input_file_id": None,
        "contexts": retry_contexts,
    }
    batch_id = await submit_batch("image", retry_lines, context_s3_key, batch_doc)
    return batch_id, context_s3_key

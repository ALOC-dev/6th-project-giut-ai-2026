"""필드 추출 요청(텍스트/이미지)을 OpenAI Batch API로 제출

- 텍스트: 등록된 수집 사이트 파싱 후 제출 (정기 수집 진입점)
- 이미지: 텍스트 결과 처리 후 비어 있는 필드가 남은 페이지만 제출 (batch_result_processor에서 호출)
- 사이트별 수집/요청 생성은 sources/, 여기서는 공통 흐름만 처리
- 결과 처리(batch_result_processor)에 필요한 페이지 정보는 custom_id별로 S3에 저장
- S3 키는 배치 metadata의 context_s3_key에 기록
"""

import asyncio
from datetime import datetime, timedelta
import json
import logging

# private 모듈이므로 requirements.txt의 openai 버전 고정(==)을 유지할 것
# (업그레이드 시 경로·시그니처 변경 여부 확인 필요)
from openai.lib._parsing._completions import type_to_response_format_param

from common.types import BatchRequestType
from config.settings import settings
from llm.batch_webhooks import ensure_batch_webhook
from llm.dto import ExtractedFields
from llm.openai_client import EXTRACTION_REQUEST_PARAMS, client
from llm.prompts import FIELDS_DESCRIPTION
from sources import SOURCES, get_source
from storage.batch_context import (
    base64_retry_context_key,
    batch_context_key,
    image_batch_context_key,
    save_batch_context,
)
from storage.collector_state import load_collector_state

logger = logging.getLogger(__name__)

BATCH_ENDPOINT = "/v1/chat/completions"
BATCH_COMPLETION_WINDOW = "24h"

COLLECT_INTERVAL = timedelta(hours=12)  # EventBridge가 서울 기준 00시, 12시에 호출


def text_request_line(
    custom_id: str, page_text: str, keys: list[str], source_name: str
) -> dict:
    """텍스트 필드 추출 요청 1건을 Batch API 입력 한 줄 형식으로 생성"""
    return _request_line(
        custom_id, "text", source_name, [{"type": "text", "text": page_text}], keys
    )


def image_request_line(
    custom_id: str, image_urls: list[str], keys: list[str], source_name: str
) -> dict:
    """이미지 필드 추출 요청 1건을 Batch API 입력 한 줄 형식으로 생성

    image_urls: 이미지 URL 또는 base64 데이터 URL
    (처음에는 URL로 보내고, OpenAI가 이미지를 가져오지 못한 요청만 base64로 재시도)
    """
    return _request_line(
        custom_id,
        "image",
        source_name,
        [{"type": "image_url", "image_url": {"url": url}} for url in image_urls],
        keys,
    )


def _request_line(
    custom_id: str,
    request_type: BatchRequestType,
    source_name: str,
    user_content: list[dict],
    keys: list[str],
) -> dict:
    """사이트의 프롬프트에 추출할 키 설명을 붙여 Batch API 입력 한 줄 생성"""
    prompt, prompt_cache_key = get_source(source_name).prompts.get(request_type)
    prompt += "\n".join(FIELDS_DESCRIPTION[key] for key in keys)

    body = {
        **EXTRACTION_REQUEST_PARAMS,
        "messages": [
            {"role": "developer", "content": [{"type": "text", "text": prompt}]},
            {"role": "user", "content": user_content},
        ],
        # chat.completions.parse()가 pydantic 모델을 변환하는 방식과 동일
        "response_format": type_to_response_format_param(
            ExtractedFields.select_fields(keys)
        ),
    }
    if prompt_cache_key:
        body["prompt_cache_key"] = prompt_cache_key

    return {
        "custom_id": custom_id,
        "method": "POST",
        "url": BATCH_ENDPOINT,
        "body": body,
    }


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
):
    """업로드된 입력 파일로 배치 생성 (웹훅 엔드포인트 등록 확인 포함)"""
    await ensure_batch_webhook(request_type)
    return await client.batches.create(
        input_file_id=input_file_id,
        endpoint=BATCH_ENDPOINT,
        completion_window=BATCH_COMPLETION_WINDOW,
        metadata={
            # 웹훅은 모든 배치 이벤트를 받으므로 수신 측에서 이 값으로 종류를 구분
            "request_type": request_type,
            "window_start": _iso(document.get("window_start")),
            "window_end": _iso(document.get("window_end")),
            "context_s3_key": context_s3_key,
        },
    )


async def resubmit_batch(
    request_type: BatchRequestType,
    context_s3_key: str,
    document: dict,
    failed_batch_id: str,
    failed_status: str,
) -> str:
    """완료되지 못한 배치를 같은 입력 파일로 다시 제출

    - 본문 재수집 없이 컨텍스트 문서와 OpenAI 입력 파일(input_file_id)을 그대로 재사용
    - 문서의 batch_id를 새 배치로 바꾸고 resubmit_count, previous_batches 기록
    반환값: 새 batch_id
    """
    batch = await _create_batch(
        request_type, document["input_file_id"], context_s3_key, document
    )
    document.setdefault("previous_batches", []).append(
        {"batch_id": failed_batch_id, "status": failed_status}
    )
    document["batch_id"] = batch.id
    document["resubmit_count"] = document.get("resubmit_count", 0) + 1
    try:
        await asyncio.to_thread(save_batch_context, context_s3_key, document)
    except Exception:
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


async def _submit_batch(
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
    batch_id = await _submit_batch("image", image_lines, context_s3_key, document)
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
    batch_id = await _submit_batch("image", retry_lines, context_s3_key, document)
    return batch_id, context_s3_key


async def _collect_all(
    start: datetime, end: datetime, saved_states: dict
) -> tuple[list[tuple[str, dict]], dict]:
    """등록된 사이트를 동시에 수집

    한 사이트가 실패해도 나머지 사이트는 계속 처리하며,
    실패한 사이트의 수집 상태는 갱신하지 않음 (다음 수집에서 같은 위치부터 재시도)

    반환값: ((사이트 이름, 페이지) 목록, 사이트별 갱신된 수집 상태)
    """
    names = list(SOURCES)
    results = await asyncio.gather(
        *(SOURCES[name].collect(start, end, saved_states.get(name)) for name in names),
        return_exceptions=True,
    )

    pages = []
    new_states = {}
    for name, result in zip(names, results):
        if isinstance(result, BaseException):
            logger.error("%s 수집 실패", name, exc_info=result)
            continue
        source_pages, state = result
        pages.extend((name, page) for page in source_pages)
        if state is not None:
            new_states[name] = state
    return pages, new_states


async def submit_extraction_batch(run_at: datetime) -> dict:
    """등록된 사이트를 파싱해 텍스트 필드 추출 요청을 배치로 제출

    run_at: 이번 수집 예정 시각 (EventBridge Scheduler의 scheduled-time, 시간대 포함)
    각 사이트는 [run_at - COLLECT_INTERVAL, run_at) 구간 또는 저장된 수집 상태를 기준으로 수집
    (예: 시립대는 게시 시각 구간, 콘테스트코리아는 목록별 마지막 str_no 이후)

    S3 컨텍스트 문서({prefix}/{end(KST) YYYYMMDDTHHMM}.json) 구성:
        window_start, window_end: 수집 구간
        source_states: 사이트별 갱신된 수집 상태 (배치 결과 처리 성공 후 저장할 것)
        batch_id, input_file_id: 제출한 배치 정보 (요청이 없으면 None)
        contexts: custom_id별 결과 처리에 필요한 페이지 정보 (source: 사이트 이름)
            (has_text_request가 False면 배치 결과 없이 이미지 추출 단계로 넘겨야 함)
            Enum은 value, 날짜는 ISO 문자열로 저장됨
        결과 처리 단계에서 추가: backend_sent_at, failed(custom_id별 실패 사유), processed_at,
            resubmit_count, previous_batches(재제출 전 배치), abandoned_at(재제출 후에도 실패),
            backend_error, unsent_competitions(백엔드가 거부해 수동 재전송이 필요한 목록)

    반환값: batch_id, input_file_id, context_s3_key, source_states,
        processed(텍스트 요청 없이 바로 결과 처리한 경우 그 결과, 아니면 None)
    """
    if run_at.utcoffset() is None:
        raise ValueError("run_at에 시간대 정보 없음")
    end = run_at
    start = end - COLLECT_INTERVAL
    saved_states = await asyncio.to_thread(load_collector_state)

    pages, new_states = await _collect_all(start, end, saved_states)

    contexts = {}
    lines = []
    for index, (name, page) in enumerate(pages):
        try:
            custom_id, context, page_text = SOURCES[name].build_request(index, page)
            line = None
            if page_text is not None:
                line = text_request_line(
                    custom_id, page_text, context["keys"], source_name=name
                )
        except Exception:
            # 한 페이지 실패가 전체 배치를 중단시키지 않도록 로그만 남기고 제외
            logger.exception("배치 요청 생성 실패: %s", page.get("source_url"))
            continue
        if custom_id in contexts:
            logger.warning("중복 custom_id 제외: %s", custom_id)
            continue
        context["source"] = name
        context["has_text_request"] = line is not None
        contexts[custom_id] = context
        if line is not None:
            lines.append(line)

    context_s3_key = batch_context_key(end)
    document = {
        "window_start": start,
        "window_end": end,
        "source_states": new_states,
        "batch_id": None,
        "input_file_id": None,
        "contexts": contexts,
    }

    processed = None
    if lines:
        await _submit_batch("text", lines, context_s3_key, document)
    else:
        logger.info("배치로 보낼 텍스트 추출 요청이 없음 (페이지 %d건)", len(contexts))
        await asyncio.to_thread(save_batch_context, context_s3_key, document)
    logger.info(
        "배치 컨텍스트 저장 완료: s3://%s/%s",
        settings.BATCH_CONTEXT_S3_BUCKET,
        context_s3_key,
    )

    if not lines and contexts:
        # 배치가 없으면 웹훅이 오지 않으므로 파서 값만으로 바로 결과 처리
        # (현재는 summary를 항상 요청하므로 발생하지 않지만, 처리 누락·수집 상태 정체 방지용)
        # 결과 처리 모듈이 이 모듈을 import하므로 순환 import를 피해 함수 안에서 import
        from services.batch_result_processor import process_batch_results

        processed = await process_batch_results([], context_s3_key)

    return {
        "batch_id": document["batch_id"],
        "input_file_id": document["input_file_id"],
        "context_s3_key": context_s3_key,
        "source_states": new_states,
        "processed": processed,
    }

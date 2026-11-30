"""등록된 수집 사이트를 파싱한 후 텍스트 필드 추출 요청을 OpenAI Batch API로 제출

collector.py의 extract_fields_from_text 호출 직전 단계까지를 담당한다.
사이트별 수집/요청 생성 로직은 sources/ 패키지에 있고, 여기서는 공통 흐름만 처리한다.
배치 결과를 받아 검증/이미지 추출/전송하는 단계는 별도 함수에서 처리하며,
그때 필요한 페이지 정보(custom_id 기준)는 S3에 JSON으로 저장하고
그 키를 배치 metadata의 context_s3_key에 기록한다.
"""

import asyncio
from datetime import datetime, timedelta
import json
import logging

from openai.lib._parsing._completions import type_to_response_format_param

from config.settings import settings
from llm.batch_webhooks import ensure_batch_webhook
from llm.dto import ExtractedFields
from llm.openai_client import client
from llm.prompts import FIELDS_DESCRIPTION
from sources import SOURCES, get_source
from storage.batch_context import batch_context_key, save_batch_context
from storage.collector_state import load_collector_state

logger = logging.getLogger(__name__)

BATCH_ENDPOINT = "/v1/chat/completions"
BATCH_COMPLETION_WINDOW = "24h"

COLLECT_INTERVAL = timedelta(hours=12)  # EventBridge가 서울 기준 00시, 12시에 호출


def text_request_line(
    custom_id: str, page_text: str, keys: list[str], source_name: str
) -> dict:
    """extract_fields_from_text와 동일한 요청 본문을 Batch API 입력 한 줄 형식으로 생성"""
    source = get_source(source_name)
    return _request_line(
        custom_id,
        source.text_prompt,
        [{"type": "text", "text": page_text}],
        keys,
        source.text_cache_key,
    )


def image_request_line(
    custom_id: str, image_urls: list[str], keys: list[str], source_name: str
) -> dict:
    """extract_fields_from_images와 동일한 요청 본문을 Batch API 입력 한 줄 형식으로 생성

    배치에서는 이미지 로드 실패 시 Base64 재요청을 할 수 없으므로 URL만 전달
    """
    source = get_source(source_name)
    return _request_line(
        custom_id,
        source.image_prompt,
        [{"type": "image_url", "image_url": {"url": url}} for url in image_urls],
        keys,
        source.image_cache_key,
    )


def _request_line(
    custom_id: str,
    prompt: str,
    user_content: list[dict],
    keys: list[str],
    prompt_cache_key: str | None,
) -> dict:
    """기본 프롬프트에 추출할 키 설명을 붙여 Batch API 입력 한 줄 생성"""
    prompt += "\n".join(FIELDS_DESCRIPTION[key] for key in keys)

    body = {
        "model": settings.OPENAI_MODEL,
        "messages": [
            {"role": "developer", "content": [{"type": "text", "text": prompt}]},
            {"role": "user", "content": user_content},
        ],
        # chat.completions.parse()가 pydantic 모델을 변환하는 방식과 동일
        "response_format": type_to_response_format_param(
            ExtractedFields.select_fields(keys)
        ),
        "store": False,
        "reasoning_effort": "low",
    }
    if prompt_cache_key:
        body["prompt_cache_key"] = prompt_cache_key

    return {
        "custom_id": custom_id,
        "method": "POST",
        "url": BATCH_ENDPOINT,
        "body": body,
    }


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

    반환값: batch_id, input_file_id, context_s3_key, source_states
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

    if not lines:
        logger.info("배치로 보낼 텍스트 추출 요청이 없음 (페이지 %d건)", len(contexts))
    else:
        jsonl = "\n".join(json.dumps(line, ensure_ascii=False) for line in lines)
        input_file = await client.files.create(
            file=("extraction_batch.jsonl", jsonl.encode("utf-8")),
            purpose="batch",
        )
        document["input_file_id"] = input_file.id
        # 배치 완료 전에 결과 처리 단계가 컨텍스트를 읽을 수 있도록 배치 생성 전에 먼저 저장
        await asyncio.to_thread(save_batch_context, context_s3_key, document)

        await ensure_batch_webhook("text")
        batch = await client.batches.create(
            input_file_id=input_file.id,
            endpoint=BATCH_ENDPOINT,
            completion_window=BATCH_COMPLETION_WINDOW,
            metadata={
                # 웹훅은 모든 배치 이벤트를 받으므로 수신 측에서 이 값으로 종류를 구분
                "request_type": "text",
                "window_start": start.isoformat(),
                "window_end": end.isoformat(),
                "context_s3_key": context_s3_key,
            },
        )
        document["batch_id"] = batch.id
        logger.info(
            "배치 제출 완료: %s (요청 %d건, 페이지 %d건)",
            batch.id,
            len(lines),
            len(contexts),
        )

    await asyncio.to_thread(save_batch_context, context_s3_key, document)
    logger.info(
        "배치 컨텍스트 저장 완료: s3://%s/%s",
        settings.BATCH_CONTEXT_S3_BUCKET,
        context_s3_key,
    )

    return {
        "batch_id": document["batch_id"],
        "input_file_id": document["input_file_id"],
        "context_s3_key": context_s3_key,
        "source_states": new_states,
    }

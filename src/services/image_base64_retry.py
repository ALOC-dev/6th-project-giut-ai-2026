"""이미지 배치에서 OpenAI가 이미지 URL을 가져오지 못한 요청을 base64 데이터 URL로 다시 만드는 기능

- 이미지 배치 결과 중 이미지 로드 오류인 줄만 골라 이미지를 직접 다운로드해 base64로 변환
- 변환에 성공한 이미지만 담아 새 요청 줄 생성 (일부 이미지만 실패하면 성공한 이미지만 전송)
- 이미지를 하나도 변환하지 못했거나 크기 제한을 넘는 페이지는 재시도하지 않음 (텍스트 단계 값으로 전송)
"""

import asyncio
import json
import logging

from services.batch_submitter import image_request_line
from utils.image import to_base64_data_url

logger = logging.getLogger(__name__)

# OpenAI가 이미지 URL을 가져오거나 해석하지 못했을 때 반환하는 에러 코드
IMAGE_FETCH_ERROR_CODES = {"invalid_image_url", "invalid_image_format", "invalid_image"}

# Batch API 입력 파일 제한(200MB)에 여유를 둔 재시도 배치 전체 크기 상한
MAX_BATCH_BYTES = 150 * 1024 * 1024
# 요청 1건의 이미지 페이로드 제한(50MB)에 여유를 둔 상한
MAX_REQUEST_BYTES = 40 * 1024 * 1024
# 이미지 다운로드·변환 동시 실행 수
CONVERT_CONCURRENCY = 8


def is_image_fetch_error(line: dict) -> bool:
    """배치 출력 한 줄이 이미지 로드 실패로 인한 오류인지 판별"""
    response = line.get("response") or {}
    error = line.get("error") or {}
    if response.get("status_code") not in (None, 200):
        error = (response.get("body") or {}).get("error") or error
    code = error.get("code")
    message = str(error.get("message") or "").lower()
    return code in IMAGE_FETCH_ERROR_CODES or "downloading" in message


async def build_base64_requests(
    contexts: dict[str, dict],
) -> tuple[dict[str, dict], list[dict]]:
    """이미지 컨텍스트(custom_id별 source, fields, keys)로 base64 이미지 요청 줄 생성

    반환값: (재시도할 custom_id별 컨텍스트, 요청 줄)
    """
    semaphore = asyncio.Semaphore(CONVERT_CONCURRENCY)

    async def convert(url: str) -> str | None:
        async with semaphore:
            try:
                return await asyncio.to_thread(to_base64_data_url, url)
            except Exception as exc:
                logger.warning("이미지 base64 변환 실패: %s (%r)", url, exc)
                return None

    async def convert_page(context: dict) -> list[str]:
        urls = context["fields"].get("images") or []
        results = await asyncio.gather(*(convert(url) for url in urls))
        return [data_url for data_url in results if data_url]

    custom_ids = list(contexts)
    converted = await asyncio.gather(
        *(convert_page(contexts[custom_id]) for custom_id in custom_ids)
    )

    retry_contexts: dict[str, dict] = {}
    lines: list[dict] = []
    total_bytes = 0
    for custom_id, data_urls in zip(custom_ids, converted):
        context = contexts[custom_id]
        source_url = context.get("source_url")
        if not data_urls:
            logger.warning("base64로 변환할 이미지가 없어 재시도 제외: %s", source_url)
            continue

        line = image_request_line(
            custom_id, data_urls, context["keys"], source_name=context["source"]
        )
        size = len(json.dumps(line, ensure_ascii=False).encode("utf-8")) + 1
        if size > MAX_REQUEST_BYTES:
            logger.warning(
                "base64 요청이 너무 커서 재시도 제외 (%.1fMB): %s",
                size / 1024 / 1024,
                source_url,
            )
            continue
        if total_bytes + size > MAX_BATCH_BYTES:
            logger.warning("base64 재시도 배치 크기 상한 초과로 제외: %s", source_url)
            continue

        total_bytes += size
        retry_contexts[custom_id] = context
        lines.append(line)

    logger.info(
        "base64 재시도 요청 %d건 생성 (대상 %d건, %.1fMB)",
        len(lines),
        len(contexts),
        total_bytes / 1024 / 1024,
    )
    return retry_contexts, lines

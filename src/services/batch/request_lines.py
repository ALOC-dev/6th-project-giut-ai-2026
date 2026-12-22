"""필드 추출 요청 1건을 OpenAI Batch API 입력 한 줄 형식으로 생성 (텍스트/이미지 공통)"""

# private 모듈이므로 requirements.txt의 openai 버전 고정(==)을 유지할 것
# (업그레이드 시 경로 및 시그니처 변경 여부 확인 필요)
from openai.lib._parsing._completions import type_to_response_format_param

from common.types import BatchRequestType
from llm.dto import ExtractedFields
from llm.openai_client import EXTRACTION_REQUEST_PARAMS
from llm.prompts import FIELDS_DESCRIPTION
from sources import get_source

BATCH_ENDPOINT = "/v1/chat/completions"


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

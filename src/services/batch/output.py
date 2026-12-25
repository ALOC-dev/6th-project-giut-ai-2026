"""OpenAI Batch API 출력 파일(JSONL) 해석 (텍스트/이미지 단계 공통)

- 출력 줄 순회, 구조화 응답 검증, 에러 코드 판별
- 줄별 토큰 사용량 기록
"""

from datetime import datetime
import json
import logging
from typing import Iterable

from openai.types import CompletionUsage
from pydantic import ValidationError

from common.types import BatchRequestType
from config.settings import settings
from llm.schema import ExtractedFields
from storage.log_store import write_gpt_usage_log

logger = logging.getLogger(__name__)

# OpenAI가 이미지 URL을 가져오거나 해석하지 못했을 때 반환하는 에러 코드
IMAGE_FETCH_ERROR_CODES = {"invalid_image_url", "invalid_image_format", "invalid_image"}


class BatchResponseError(Exception):
    """배치 응답 한 줄이 실패했거나 형식에 맞지 않을 때 발생하는 예외"""


def iter_output_lines(batch_output: str | Iterable[dict]) -> Iterable[dict]:
    """JSONL 문자열 또는 이미 파싱된 줄 목록을 dict 단위로 반환

    JSON 객체로 읽을 수 없는 줄은 로그만 남기고 건너뜀 (한 줄 때문에 배치 전체가 실패하지 않도록)
    건너뛴 줄의 페이지는 결과 처리 단계에서 '배치 응답 없음' 실패로 기록됨
    """
    if isinstance(batch_output, str):
        for line_no, line in enumerate(batch_output.splitlines(), start=1):
            if not line.strip():
                continue
            try:
                parsed = json.loads(line)
            except json.JSONDecodeError as exc:
                logger.error(
                    "배치 출력 %d번째 줄 JSON 파싱 실패, 건너뜀: %s", line_no, exc
                )
                continue
            if not isinstance(parsed, dict):
                logger.error(
                    "배치 출력 %d번째 줄이 JSON 객체가 아님, 건너뜀: %s",
                    line_no,
                    type(parsed).__name__,
                )
                continue
            yield parsed
    else:
        yield from batch_output


def index_by_custom_id(
    batch_output: str | Iterable[dict], page_contexts: dict[str, dict]
) -> dict[str, dict]:
    """컨텍스트에 있는 custom_id의 응답 줄만 custom_id별로 모음"""
    responses = {}
    for line in iter_output_lines(batch_output):
        custom_id = line.get("custom_id")
        if custom_id not in page_contexts:
            logger.warning("컨텍스트에 없는 custom_id 응답 무시: %s", custom_id)
            continue
        responses[custom_id] = line
    return responses


def parse_response_line(line: dict, keys: list[str]) -> dict:
    """배치 출력 한 줄에서 구조화 응답을 꺼내 SelectedExtractedFields로 검증

    반환값의 Enum 및 날짜는 Python 객체로 변환됨
    """
    if line.get("error"):
        raise BatchResponseError(f"배치 요청 실패: {line['error']}")

    response = line.get("response") or {}
    if response.get("status_code") != 200:
        raise BatchResponseError(
            f"응답 상태 코드 오류 ({response.get('status_code')}): {response.get('body')}"
        )

    # 응답 구조가 예상과 다르면 KeyError 대신 원인을 알 수 있는 실패 사유로 기록
    choices = (response.get("body") or {}).get("choices") or []
    if not choices:
        raise BatchResponseError("응답 본문 형식 오류: choices 없음")
    choice = choices[0] or {}
    message = choice.get("message") or {}
    if not message:
        raise BatchResponseError("응답 본문 형식 오류: message 없음")
    if message.get("refusal"):
        raise BatchResponseError(f"모델이 응답 거부: {message['refusal']}")
    if choice.get("finish_reason") != "stop":
        raise BatchResponseError(f"응답 미완료: {choice.get('finish_reason')}")

    content = message.get("content")
    if not content:
        raise BatchResponseError("응답 본문 형식 오류: content 없음")
    model = ExtractedFields.subset_model(keys)
    try:
        return model.model_validate_json(content).to_dict()
    except ValidationError as exc:
        raise BatchResponseError(f"응답 형식 오류: {exc}") from exc


def _line_error_type(line: dict) -> str | None:
    """실패한 응답 줄의 에러 코드 (성공이면 None)"""
    if line.get("error"):
        return (line["error"] or {}).get("code") or "batch_error"
    response = line.get("response") or {}
    status_code = response.get("status_code")
    if status_code != 200:
        body = response.get("body") or {}
        return (body.get("error") or {}).get("code") or f"http_{status_code}"
    return None


def is_image_fetch_error(line: dict) -> bool:
    """배치 출력 한 줄이 이미지 로드 실패로 인한 오류인지 판별"""
    response = line.get("response") or {}
    error = line.get("error") or {}
    if response.get("status_code") not in (None, 200):
        error = (response.get("body") or {}).get("error") or error
    code = error.get("code")
    message = str(error.get("message") or "").lower()
    return code in IMAGE_FETCH_ERROR_CODES or "downloading" in message


def _from_timestamp(value: int | None) -> datetime | None:
    return datetime.fromtimestamp(value, settings.TIMEZONE) if value else None


def log_batch_usage(
    batch_output: str | Iterable[dict],
    page_contexts: dict[str, dict],
    request_type: BatchRequestType,
    batch_id: str | None,
    batch_created_at: int | None = None,
) -> None:
    """배치 출력 줄별 토큰 사용량을 GPT 사용량 로그에 기록 (S3 업로드는 flush_logs()에서 수행)

    - started_at: 배치 생성 시각, ended_at: 응답 생성 시각(body.created)
    - 기록 실패는 결과 처리에 영향을 주지 않도록 로그만 남김
    """
    started_at = _from_timestamp(batch_created_at)
    for line in iter_output_lines(batch_output):
        try:
            custom_id = line.get("custom_id")
            body = (line.get("response") or {}).get("body") or {}
            usage = body.get("usage")
            error_type = _line_error_type(line)
            write_gpt_usage_log(
                CompletionUsage.model_validate(usage) if usage else None,
                source_url=(page_contexts.get(custom_id) or {}).get("source_url"),
                request_type=request_type,
                model=body.get("model") or settings.OPENAI_MODEL,
                started_at=started_at,
                ended_at=_from_timestamp(body.get("created")),
                status="error" if error_type else "success",
                error_type=error_type,
                batch_id=batch_id,
                custom_id=custom_id,
            )
        except Exception:
            logger.exception("배치 사용량 기록 실패: %s", line.get("custom_id"))

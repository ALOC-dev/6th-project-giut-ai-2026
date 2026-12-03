from datetime import datetime
import logging
import time
from typing import Any, Mapping

import requests
from pydantic import TypeAdapter

from api.dto import CompetitionBatchRequest
from config.settings import settings
from utils.log_handler import write_backend_request_log

COMPETITIONS_API_URL = settings.COMPETITIONS_API_URL
logger = logging.getLogger(__name__)

_competition_list_adapter = TypeAdapter(list[CompetitionBatchRequest])

# 일시적 오류로 보고 재시도할 상태 코드 (그 외 4xx는 재시도해도 같으므로 바로 실패)
RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}
# 결과 처리는 웹훅과 분리된 비동기 호출에서 실행되므로 Lambda 제한시간 안에서 최대 3회 시도
MAX_ATTEMPTS = 3
RETRY_BACKOFF_SECONDS = 1.0


def post_competition(
    extracted_fields: list[Mapping[str, Any]],
    x_ai_api_key: str,
    *,
    timeout: float = 30.0,
    max_attempts: int = MAX_ATTEMPTS,
) -> requests.Response:
    """추출된 필드를 list[CompetitionBatchRequest] 형식으로 검증 후 전송

    - 연결 오류·타임아웃, 429, 5xx는 재시도 (시도마다 요청 로그 기록)
    - 그 외 4xx는 재시도 없이 실패
    """
    if not x_ai_api_key or not x_ai_api_key.strip():
        raise ValueError("X-AI-API-Key must be provided")

    competitions = _competition_list_adapter.validate_python(extracted_fields)
    payload = _competition_list_adapter.dump_python(competitions, mode="json")

    for attempt in range(1, max_attempts + 1):
        try:
            response = _send(payload, x_ai_api_key.strip(), timeout)
        except requests.RequestException as exc:
            if attempt == max_attempts:
                raise
            logger.warning(
                "백엔드 전송 오류, 재시도 (%d/%d): %r", attempt, max_attempts, exc
            )
        else:
            if response.ok:
                return response
            logger.error(
                "백엔드 전송 실패 (%s): %s",
                response.status_code,
                response.text[:2000],
            )
            if (
                response.status_code not in RETRYABLE_STATUS_CODES
                or attempt == max_attempts
            ):
                response.raise_for_status()
            logger.warning("백엔드 전송 재시도 (%d/%d)", attempt, max_attempts)
        time.sleep(RETRY_BACKOFF_SECONDS * attempt)

    raise AssertionError("unreachable")


def _send(payload: list[dict], x_ai_api_key: str, timeout: float) -> requests.Response:
    """요청 1회 전송 및 요청 로그 기록"""
    sent_at = datetime.now(settings.TIMEZONE)
    response = None
    error = None
    try:
        response = requests.post(
            COMPETITIONS_API_URL,
            json=payload,
            headers={"X-AI-API-Key": x_ai_api_key},
            timeout=timeout,
        )
        return response
    except requests.RequestException as exc:
        error = exc
        raise
    finally:
        write_backend_request_log(
            payload,
            url=COMPETITIONS_API_URL,
            sent_at=sent_at,
            response=response,
            error=error,
        )

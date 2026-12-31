from datetime import datetime
import logging
import time
from typing import Any, Mapping

import requests
from pydantic import TypeAdapter

from api.dto import CompetitionBatchRequest
from config.settings import settings
from storage.log_store import write_backend_request_log

logger = logging.getLogger(__name__)

_competition_list_adapter = TypeAdapter(list[CompetitionBatchRequest])

# ---- 백엔드 응답 상태 코드별 재시도 정책 ----
# 1) 이 호출 안에서 바로 재시도: 일시적 오류
RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}
# 2) 바로 재시도하지는 않지만 영구 실패로 보지 않는 4xx: 인증 설정 수정이나 시간 경과로 해결될 수 있음
#    → 예외를 전파해 웹훅 재전송(Lambda 재시도)으로 다시 시도
RECOVERABLE_CLIENT_ERROR_CODES = {401, 403, 408, 429}
# 3) 그 외 4xx(400, 422 등): 요청 내용 문제라 다시 보내도 같은 오류가 발생하므로 영구 실패 (is_permanent_error)

# 결과 처리는 웹훅과 분리된 비동기 호출에서 실행되므로 Lambda 제한시간 안에서 최대 3회 시도
# (최악의 경우 REQUEST_TIMEOUT_SECONDS × MAX_ATTEMPTS + RETRY_BACKOFF_SECONDS만큼 소요)
REQUEST_TIMEOUT_SECONDS = 30.0
MAX_ATTEMPTS = 3
RETRY_BACKOFF_SECONDS = 1.0


class BackendResponseError(requests.HTTPError):
    """백엔드가 4xx/5xx로 응답함 (수집 중 발생한 다른 사이트의 HTTPError와 구분)"""


def is_permanent_error(exc: requests.HTTPError) -> bool:
    """다시 보내도 결과가 같은 요청 오류(4xx 중 RECOVERABLE_CLIENT_ERROR_CODES 제외)인지 판별"""
    status_code = exc.response.status_code if exc.response is not None else None
    return (
        status_code is not None
        and 400 <= status_code < 500
        and status_code not in RECOVERABLE_CLIENT_ERROR_CODES
    )


# 백엔드 응답이 SNS 알림(메시지 256KB 제한)으로 전달되므로 응답 본문 크기를 제한
MAX_RESPONSE_BODY_BYTES = 100_000
TRUNCATED_BODY_CHARS = 20_000


def summarize_response(response: requests.Response) -> dict:
    """성공 알림에 담을 백엔드 응답 (JSON이면 파싱한 값, 아니거나 너무 크면 문자열)"""
    if len(response.content) > MAX_RESPONSE_BODY_BYTES:
        body = response.text[:TRUNCATED_BODY_CHARS] + "...(생략)"
    else:
        try:
            body = response.json()
        except ValueError:
            body = response.text
    return {"status_code": response.status_code, "body": body}


def post_competitions(
    competitions: list[Mapping[str, Any]],
    x_ai_api_key: str,
    url: str,
    *,
    timeout: float = REQUEST_TIMEOUT_SECONDS,
    max_attempts: int = MAX_ATTEMPTS,
) -> requests.Response:
    """추출된 필드를 list[CompetitionBatchRequest] 형식으로 검증 후 백엔드 한 곳(url)에 전송

    - 연결 오류·타임아웃, 429, 5xx는 재시도 (시도마다 요청 로그 기록)
    - 그 외 4xx는 재시도 없이 실패
    """
    if not x_ai_api_key or not x_ai_api_key.strip():
        raise ValueError("X-AI-API-Key must be provided")

    validated = _competition_list_adapter.validate_python(competitions)
    payload = _competition_list_adapter.dump_python(validated, mode="json")

    for attempt in range(1, max_attempts + 1):
        try:
            response = _send(url, payload, x_ai_api_key.strip(), timeout)
        except requests.RequestException as exc:
            if attempt == max_attempts:
                raise
            logger.warning(
                "백엔드 전송 오류, 재시도 (%d/%d): %s %r",
                attempt,
                max_attempts,
                url,
                exc,
            )
        else:
            if response.ok:
                return response
            logger.error(
                "백엔드 전송 실패 (%s): %s %s",
                response.status_code,
                url,
                response.text[:2000],
            )
            if (
                response.status_code not in RETRYABLE_STATUS_CODES
                or attempt == max_attempts
            ):
                raise BackendResponseError(
                    f"백엔드 오류 응답 {response.status_code}: {url}",
                    response=response,
                )
            logger.warning("백엔드 전송 재시도 (%d/%d): %s", attempt, max_attempts, url)
        time.sleep(RETRY_BACKOFF_SECONDS * attempt)

    raise AssertionError("unreachable")


def _send(
    url: str, payload: list[dict], x_ai_api_key: str, timeout: float
) -> requests.Response:
    """요청 1회 전송 및 요청 로그 기록"""
    sent_at = datetime.now(settings.TIMEZONE)
    response = None
    error = None
    try:
        response = requests.post(
            url,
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
            url=url,
            sent_at=sent_at,
            response=response,
            error=error,
        )

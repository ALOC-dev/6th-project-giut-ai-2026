"""GPT 사용량, 백엔드 요청, API 요청 기록을 S3에 저장

S3 객체는 이어쓰기가 불가능하므로 다음과 같이 저장
- gpt_usage: 메모리에 모아 두었다가 flush_logs() 호출 시 JSONL 객체 하나로 업로드
  (Lambda 핸들러 끝에서 finally로 flush_logs()를 호출해야 함)
- backend_requests: 실행당 호출 횟수가 적고 유실되면 안 되므로 호출할 때마다 바로 업로드

키 형식: {LOG_S3_PREFIX}/{종류}/{YYYY-MM-DD}/{종류}_{YYYYMMDDTHHMMSS}_{uuid}.{jsonl|json}
(날짜는 서울 기준. 오래된 로그 삭제는 버킷 수명 주기 규칙으로 관리)
"""

from datetime import datetime
import json
import logging
from threading import Lock
from typing import Any, Literal
from uuid import uuid4

from openai.types import CompletionUsage
from pydantic import BaseModel
import requests

from common.types import BatchRequestType
from config.settings import settings
from storage.s3 import s3_client

logger = logging.getLogger(__name__)

GPT_USAGE_LOG = "gpt_usage"
BACKEND_REQUEST_LOG = "backend_requests"

_buffer_lock = Lock()
_buffers: dict[str, list[str]] = {GPT_USAGE_LOG: []}
# 업로드에 성공한 로그 객체 위치 (take_saved_log_uris()로 꺼내 알림에 담음)
_saved_uris: list[str] = []


def _log_key(kind: str, at: datetime, extension: str) -> str:
    at = at.astimezone(settings.TIMEZONE)
    return (
        f"{settings.LOG_S3_PREFIX}/{kind}/{at.date().isoformat()}/"
        f"{kind}_{at:%Y%m%dT%H%M%S}_{uuid4().hex[:8]}.{extension}"
    )


def _put_log(key: str, body: str, content_type: str) -> None:
    s3_client.put_object(
        Bucket=settings.LOG_S3_BUCKET,
        Key=key,
        Body=body.encode("utf-8"),
        ContentType=f"{content_type}; charset=utf-8",
    )
    with _buffer_lock:
        _saved_uris.append(f"s3://{settings.LOG_S3_BUCKET}/{key}")


def take_saved_log_uris() -> list[str]:
    """마지막으로 꺼낸 뒤 저장된 로그 파일들의 S3 위치를 반환하고 목록을 비움"""
    with _buffer_lock:
        uris = _saved_uris[:]
        _saved_uris.clear()
    return uris


def _buffer_line(kind: str, line: str) -> None:
    with _buffer_lock:
        _buffers[kind].append(line)


def flush_logs() -> None:
    """메모리에 모아 둔 로그를 종류별 JSONL 객체로 업로드

    업로드에 실패한 종류는 버퍼에 다시 넣어 다음 flush에서 재시도
    (Lambda warm start 시 같은 실행 환경에서 재사용됨)
    """
    with _buffer_lock:
        pending = {kind: lines for kind, lines in _buffers.items() if lines}
        for kind in pending:
            _buffers[kind] = []

    now = datetime.now(settings.TIMEZONE)
    for kind, lines in pending.items():
        try:
            _put_log(
                _log_key(kind, now, "jsonl"),
                "\n".join(lines) + "\n",
                "application/x-ndjson",
            )
        except Exception:
            logger.exception("%s 로그 업로드 실패 (%d건)", kind, len(lines))
            with _buffer_lock:
                _buffers[kind][:0] = lines


def write_gpt_usage_log(
    usage: CompletionUsage | None,
    *,
    source_url: str | None,
    request_type: BatchRequestType,
    model: str = settings.OPENAI_MODEL,
    started_at: datetime | None = None,
    ended_at: datetime | None = None,
    status: Literal["success", "error"] = "success",
    error_type: str | None = None,
    batch_id: str | None = None,
    custom_id: str | None = None,
) -> None:
    """GPT 요청 한 건의 토큰 사용량을 버퍼에 기록 (시작·종료 시각이 모두 있으면 elapsed_ms 계산)

    - 배치 요청: started_at은 배치 생성 시각, ended_at은 응답 생성 시각
    - 잘못된 인자는 ValueError, 기록 실패는 로그만 남기고 무시
    - 실제 업로드는 flush_logs()에서 수행
    """
    if any(at is not None and at.utcoffset() is None for at in (started_at, ended_at)):
        raise ValueError("started_at, ended_at에 시간대가 필요합니다.")
    if request_type not in {"text", "image"}:
        raise ValueError("request_type은 text 또는 image여야 합니다.")

    if started_at is not None:
        started_at = started_at.astimezone(settings.TIMEZONE)
    if ended_at is not None:
        ended_at = ended_at.astimezone(settings.TIMEZONE)
    elapsed_ms = None
    if started_at is not None and ended_at is not None:
        elapsed_ms = (ended_at - started_at).total_seconds() * 1000
        if elapsed_ms < 0:
            # 벽시계 기준이라 NTP 보정 등으로 뒤로 갈 수 있으므로 0으로 기록
            logger.warning(
                "GPT 호출 종료 시각이 시작 시각보다 빠름: %s < %s", ended_at, started_at
            )
            elapsed_ms = 0.0

    prompt_details = usage.prompt_tokens_details if usage else None
    completion_details = usage.completion_tokens_details if usage else None
    record = {
        "batch_id": batch_id,
        "custom_id": custom_id,
        "source_url": source_url,
        "type": request_type,
        "model": model,
        "status": status,
        "error_type": error_type,
        "started_at": (
            started_at.isoformat(timespec="milliseconds") if started_at else None
        ),
        "ended_at": ended_at.isoformat(timespec="milliseconds") if ended_at else None,
        "elapsed_ms": round(elapsed_ms, 3) if elapsed_ms is not None else None,
        "input_tokens": usage.prompt_tokens if usage else None,
        "cached_input_tokens": prompt_details.cached_tokens if prompt_details else None,
        "output_tokens": usage.completion_tokens if usage else None,
        "reasoning_tokens": (
            completion_details.reasoning_tokens if completion_details else None
        ),
    }
    try:
        _buffer_line(
            GPT_USAGE_LOG, json.dumps(record, ensure_ascii=False, allow_nan=False)
        )
    except Exception:
        # 기록 실패가 GPT 추출 결과에 영향을 주지 않도록 로그만 남김
        logger.exception("GPT 사용량 기록 실패")


def _response_body_for_log(response: requests.Response | None) -> Any:
    """201 응답은 JSON 객체로, 그 외에는 원문 문자열로 반환"""
    if response is None:
        return None
    if response.status_code == 201:
        try:
            return response.json()
        except ValueError:
            pass
    return response.text


def write_backend_request_log(
    payload: list[dict],
    *,
    url: str,
    sent_at: datetime,
    response: requests.Response | None,
    error: Exception | None,
) -> None:
    """백엔드로 보낸 요청 본문과 응답 결과를 요청 한 건당 JSON 객체 하나로 바로 업로드"""
    try:
        sent_at = sent_at.astimezone(settings.TIMEZONE)
        record = {
            "sent_at": sent_at.isoformat(timespec="seconds"),
            "url": url,
            "count": len(payload),
            "status_code": response.status_code if response is not None else None,
            "response_body": _response_body_for_log(response),
            "error": repr(error) if error is not None else None,
            "payload": payload,
        }
        _put_log(
            _log_key(BACKEND_REQUEST_LOG, sent_at, "json"),
            json.dumps(record, ensure_ascii=False, indent=2),
            "application/json",
        )
    except Exception:
        # 기록 실패가 전송 결과에 영향을 주지 않도록 로그만 남김
        logger.exception("백엔드 요청 기록 실패")

"""OpenAI Batch API 텍스트 필드 추출 결과를 후처리/필터링 후 백엔드로 전송

batch_submitter.py에서 저장한 S3 컨텍스트 문서를 불러와 custom_id별 context에 배치 응답 필드를 합친 뒤 필터링한다.
- 비어 있는 필드가 없거나 이미지가 없는 페이지: CompetitionBatchRequest 형식으로 바로 전송
- 비어 있는 필드가 있고 이미지가 있는 페이지: 이미지 필드 추출 배치로 제출
  → 이미지 배치 완료 후 process_image_batch_results에서 합쳐 전송

웹훅 라우트(/text, /images)에서는 process_completed_batch(batch_id, 종류)를 호출
"""

import asyncio
from datetime import datetime
import json
import logging
from typing import Any, Iterable

from openai.types import CompletionUsage
from pydantic import ValidationError
import requests

from api.dto import CompetitionBatchRequest
from services.backend_client import post_competition
from config.settings import settings
from llm.batch_webhooks import BatchRequestType
from llm.dto import (
    ActivityKindEnum,
    CategoryEnum,
    TargetParticipantsEnum,
    ExtractedFields,
)
from llm.openai_client import client
from llm.prompts import FIELDS_DESCRIPTION
from services.batch_submitter import (
    image_request_line,
    resubmit_batch,
    submit_base64_image_batch,
    submit_image_batch,
)
from services.image_base64_retry import build_base64_requests, is_image_fetch_error
from storage.batch_context import load_batch_context, save_batch_context
from storage.collector_state import save_collector_state
from utils.log_handler import write_gpt_usage_log

logger = logging.getLogger(__name__)

# CompetitionBatchRequest로 보낼 필드 (context의 source, keys 등 내부용 키 제외)
COMPETITION_FIELDS = (*FIELDS_DESCRIPTION, "images", "urls")


class InvalidContestError(Exception):
    """필드 추출 결과가 조건에 맞지 않을 시 발생하는 예외"""


class BatchResponseError(Exception):
    """배치 응답 한 줄이 실패했거나 형식에 맞지 않을 때 발생하는 예외"""


def _iter_output_lines(batch_output: str | Iterable[dict]) -> Iterable[dict]:
    """JSONL 문자열 또는 이미 파싱된 줄 목록을 dict 단위로 반환"""
    if isinstance(batch_output, str):
        for line in batch_output.splitlines():
            if line.strip():
                yield json.loads(line)
    else:
        yield from batch_output


def _from_timestamp(value: int | None) -> datetime | None:
    return datetime.fromtimestamp(value, settings.TIMEZONE) if value else None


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


def log_batch_usage(
    batch_output: str | Iterable[dict],
    contexts: dict[str, dict],
    request_type: BatchRequestType,
    batch_id: str | None,
    batch_created_at: int | None = None,
) -> None:
    """배치 출력 줄별 토큰 사용량을 GPT 사용량 로그에 기록 (S3 업로드는 flush_logs()에서 수행)

    - started_at: 배치 생성 시각, ended_at: 응답 생성 시각(body.created)
    - 기록 실패는 결과 처리에 영향을 주지 않도록 로그만 남김
    """
    started_at = _from_timestamp(batch_created_at)
    for line in _iter_output_lines(batch_output):
        try:
            custom_id = line.get("custom_id")
            body = (line.get("response") or {}).get("body") or {}
            usage = body.get("usage")
            error_type = _line_error_type(line)
            write_gpt_usage_log(
                CompletionUsage.model_validate(usage) if usage else None,
                source_url=(contexts.get(custom_id) or {}).get("source_url"),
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


def _parse_response_line(line: dict, keys: list[str]) -> dict:
    """배치 출력 한 줄에서 구조화 응답을 꺼내 SelectedExtractedFields로 검증

    반환값의 Enum·날짜는 파이썬 객체로 변환됨
    """
    if line.get("error"):
        raise BatchResponseError(f"배치 요청 실패: {line['error']}")

    response = line.get("response") or {}
    if response.get("status_code") != 200:
        raise BatchResponseError(
            f"응답 상태 코드 오류 ({response.get('status_code')}): {response.get('body')}"
        )

    choice = response["body"]["choices"][0]
    message = choice["message"]
    if message.get("refusal"):
        raise BatchResponseError(f"모델이 응답을 거부함: {message['refusal']}")
    if choice.get("finish_reason") != "stop":
        raise BatchResponseError(f"응답이 완료되지 않음: {choice.get('finish_reason')}")

    model = ExtractedFields.select_fields(keys)
    try:
        return model.model_validate_json(message["content"]).to_dict()
    except ValidationError as exc:
        raise BatchResponseError(f"응답 형식 오류: {exc}") from exc


def _typed_prefilled(prefilled: dict) -> dict:
    """S3에 문자열로 저장된 파서 추출값(Enum value, ISO 날짜)을 다시 파이썬 객체로 변환"""
    if not prefilled:
        return {}
    return (
        ExtractedFields.select_fields(list(prefilled))
        .model_validate(prefilled)
        .to_dict()
    )


def _merge_fields(context: dict) -> dict:
    """응답이 합쳐진 context를 CompetitionBatchRequest 필드 형태로 모은 뒤 텍스트 기준 필터링

    InvalidContestError: 등록 기준에 맞지 않는 활동
    """
    fields = {key: None for key in FIELDS_DESCRIPTION}
    fields.update(_typed_prefilled(context.get("prefilled", {})))
    fields.update({key: context[key] for key in COMPETITION_FIELDS if key in context})
    if fields.get("images") is not None:
        # 콘테스트코리아 대표 이미지가 없으면 빈 문자열이 들어오므로 제외
        fields["images"] = [url for url in fields["images"] if url]

    check_valid_activity_after_text(fields)
    return fields


def _finalize_competition(fields: dict) -> dict:
    """카테고리 기본값 지정 후 전송 전 개별 검증"""
    if not fields["category"]:
        # 카테고리 분류에 실패했을 경우 '기타'로 분류
        fields["category"] = [CategoryEnum.ETC]

    # 백엔드 전송 시 한 건 때문에 전체 요청이 실패하지 않도록 미리 개별 검증
    CompetitionBatchRequest.model_validate(fields)
    return fields


def check_valid_activity_after_text(extracted_fields: dict):
    """참여할 수 없는 활동이거나 팀 참가가 불가능한 경우 필터링 함수"""
    application_end_at = extracted_fields.get("application_end_at", None)
    target_participants = extracted_fields.get("target_participants", None)
    activity_kind = extracted_fields.get("activity_kind", None)
    is_team = extracted_fields.get("is_team", None)

    error_message = ""

    if (
        application_end_at is not None
        and application_end_at < datetime.now(settings.TIMEZONE).date()
    ):
        error_message = "마감일이 지난 활동입니다."
    elif target_participants == TargetParticipantsEnum.NONE:
        error_message = "대학(원)생이 참가할 수 없는 활동입니다."
    elif activity_kind == ActivityKindEnum.INVALID_ACTIVITY:
        error_message = "공모전 및 대외활동에 해당하지 않습니다."
    elif is_team == False:
        error_message = "팀으로 참가할 수 없는 활동입니다."

    if error_message:
        logger.debug("[필터링됨] %s", extracted_fields)
        raise InvalidContestError(error_message)


def check_valid_activity_after_image(extracted_fields: dict):
    check_valid_activity_after_text(extracted_fields)

    application_end_at = extracted_fields.get("application_end_at", None)
    is_team = extracted_fields.get("is_team", None)

    error_message = ""

    if not application_end_at:
        error_message = "신청 마감일 정보를 찾을 수 없습니다."
    elif not is_team:
        error_message = "팀으로 참가할 수 없는 활동입니다."

    if error_message:
        logger.debug("[필터링됨] %s", extracted_fields)
        raise InvalidContestError(error_message)


def merge_batch_results(
    contexts: dict[str, dict],
    batch_output: str | Iterable[dict],
    failed: dict[str, str] | None = None,
) -> tuple[list[dict], dict[str, dict], list[dict]]:
    """custom_id별 context에 배치 응답 필드를 추가하고 다음 단계별로 분류

    - 필터링된 페이지는 제외
    - 응답이 실패했거나 없는 페이지, 후처리 중 예외가 난 페이지는 제외하고 failed에 사유 기록
    - has_text_request가 False인 페이지는 파서 추출값(prefilled)만으로 처리
    - 텍스트 추출 후에도 비어 있는 필드가 있고 이미지가 있으면 이미지 추출 대상으로 분류

    반환값: (바로 전송할 공모전 목록, custom_id별 이미지 추출 대기 컨텍스트, 이미지 배치 요청 줄)
    """
    responses = {}
    for line in _iter_output_lines(batch_output):
        custom_id = line.get("custom_id")
        if custom_id not in contexts:
            logger.warning("컨텍스트에 없는 custom_id 응답 무시: %s", custom_id)
            continue
        responses[custom_id] = line

    competitions = []
    image_contexts = {}
    image_lines = []
    for custom_id, context in contexts.items():
        source_url = context.get("source_url")
        try:
            if context.get("has_text_request"):
                line = responses.get(custom_id)
                if line is None:
                    raise BatchResponseError("배치 응답 없음")
                context.update(_parse_response_line(line, context["keys"]))
            fields = _merge_fields(context)

            missing_keys = [key for key in FIELDS_DESCRIPTION if fields[key] is None]
            image_urls = fields.get("images") or []
            if missing_keys and image_urls:
                image_lines.append(
                    image_request_line(
                        custom_id,
                        image_urls,
                        missing_keys,
                        source_name=context["source"],
                    )
                )
                image_contexts[custom_id] = {
                    "source": context.get("source"),
                    "source_url": source_url,
                    "fields": fields,
                    "keys": missing_keys,
                }
            else:
                competitions.append(_finalize_competition(fields))
        except InvalidContestError as exc:
            # 등록 기준에 맞지 않는 활동은 정상 필터링이므로 traceback 없이 기록
            logger.info("필터링됨: %s (%s)", source_url, exc)
        except BatchResponseError as exc:
            logger.error("배치 응답 처리 실패: %s %s (%s)", custom_id, source_url, exc)
            _record_failure(failed, custom_id, exc)
        except Exception as exc:
            # 한 페이지 실패가 전체 처리를 중단시키지 않도록 제외 후 실패 목록에 기록
            logger.exception("배치 결과 후처리 실패: %s %s", custom_id, source_url)
            _record_failure(failed, custom_id, exc)

    return competitions, image_contexts, image_lines


def _source_states(document: dict) -> dict:
    """컨텍스트 문서의 사이트별 수집 상태 (사이트별 구조 이전에 제출된 문서의 last_str_nos도 지원)"""
    if "source_states" in document:
        return document["source_states"] or {}
    if document.get("last_str_nos"):
        return {"contest_korea": document["last_str_nos"]}
    return {}


def _record_failure(failed: dict[str, str] | None, custom_id: str, exc: Exception):
    if failed is not None:
        failed[custom_id] = f"{type(exc).__name__}: {exc}"


def _report_failures(kind: str, context_s3_key: str, failed: dict[str, str]) -> None:
    """실패 페이지는 컨텍스트 문서의 failed에 남아 수동 재처리 가능 (수집 상태는 이미 진행됨)"""
    if failed:
        logger.error(
            "%s 배치에서 처리하지 못한 페이지 %d건 (재처리 필요, 컨텍스트: %s): %s",
            kind,
            len(failed),
            context_s3_key,
            ", ".join(failed),
        )


# 다시 보내도 결과가 같은 4xx에서 제외할 코드 (인증 설정 수정이나 시간 경과로 해결될 수 있음)
_RETRYABLE_CLIENT_ERRORS = {401, 403, 408, 429}


def _is_permanent_backend_error(exc: requests.HTTPError) -> bool:
    status_code = exc.response.status_code if exc.response is not None else None
    return (
        status_code is not None
        and 400 <= status_code < 500
        and status_code not in _RETRYABLE_CLIENT_ERRORS
    )


async def _post_once(
    context_s3_key: str, document: dict, competitions: list[dict]
) -> bool:
    """백엔드 전송 후 문서에 backend_sent_at 기록 (이후 단계 실패로 재처리될 때 중복 전송 방지)

    - 요청 내용 문제인 4xx(400, 422 등): 웹훅 재전송으로 반복 실패하지 않도록 예외를 전파하지 않고
      문서에 backend_error와 전송하지 못한 목록(unsent_competitions)을 남겨 수동 재전송
    - 그 외 실패(5xx, 연결 오류, 401/403/408/429): 예외 전파 → 웹훅 500 → OpenAI 재전송으로 재시도
    반환값: 백엔드에 전송했는지(이미 전송한 경우 포함)
    """
    if document.get("backend_sent_at"):
        logger.info("이미 백엔드로 전송된 컨텍스트, 전송 생략: %s", context_s3_key)
        return True
    if competitions:
        try:
            await asyncio.to_thread(
                post_competition, competitions, settings.X_AI_API_KEY
            )
        except requests.HTTPError as exc:
            if not _is_permanent_backend_error(exc):
                raise
            logger.error(
                "백엔드가 요청을 거부함 (%s), 재시도 중단하고 컨텍스트에 기록: %s",
                exc.response.status_code,
                context_s3_key,
            )
            document["backend_error"] = {
                "status_code": exc.response.status_code,
                "body": exc.response.text[:2000],
                "at": datetime.now(settings.TIMEZONE),
            }
            document["unsent_competitions"] = competitions
            await asyncio.to_thread(save_batch_context, context_s3_key, document)
            return False
    document["backend_sent_at"] = datetime.now(settings.TIMEZONE)
    await asyncio.to_thread(save_batch_context, context_s3_key, document)
    return True


async def _mark_processed(context_s3_key: str, document: dict) -> None:
    """웹훅 중복 수신 시 다시 처리하지 않도록 컨텍스트 문서에 처리 완료 시각 기록"""
    document["processed_at"] = datetime.now(settings.TIMEZONE)
    await asyncio.to_thread(save_batch_context, context_s3_key, document)


async def process_batch_results(
    batch_output: str | Iterable[dict],
    context_s3_key: str,
    batch_created_at: int | None = None,
) -> dict:
    """텍스트 배치 응답을 컨텍스트와 합쳐 이미지 배치 제출 및 백엔드 전송

    batch_output: 배치 출력 파일 내용(JSONL 문자열) 또는 줄 단위 dict 목록
    context_s3_key: 배치 metadata의 context_s3_key
    batch_created_at: 배치 생성 시각(unix 초, 사용량 로그용)

    이미지 배치 제출과 백엔드 전송이 성공하면(또는 보낼 공모전이 없으면)
    컨텍스트의 source_states를 수집 상태로 저장하고 처리 완료로 표시
    실패 시 예외를 그대로 전파하며 수집 상태는 갱신하지 않음 (다음 수집에서 재시도)
    이미 처리 완료된 컨텍스트면 아무것도 하지 않음 (웹훅 중복 수신 대비)

    반환값: total(페이지 수), sent(전송 건수), image_requests(이미지 배치 요청 수),
        image_batch_id, image_context_s3_key, context_s3_key
    """
    document = await asyncio.to_thread(load_batch_context, context_s3_key)
    if document.get("processed_at"):
        logger.info("이미 처리된 텍스트 배치 컨텍스트: %s", context_s3_key)
        return {"skipped": "already_processed", "context_s3_key": context_s3_key}
    contexts = document.get("contexts", {})

    failed: dict[str, str] = {}
    competitions, image_contexts, image_lines = merge_batch_results(
        contexts, batch_output, failed
    )

    image_batch_id = document.get("image_batch_id")
    image_context_s3_key = document.get("image_context_s3_key")
    if image_lines and image_batch_id is None:
        image_batch_id, image_context_s3_key = await submit_image_batch(
            document, context_s3_key, image_contexts, image_lines
        )
        # 이후 단계 실패로 재처리될 때 이미지 배치를 다시 제출하지 않도록 기록
        document["image_batch_id"] = image_batch_id
        document["image_context_s3_key"] = image_context_s3_key
        await asyncio.to_thread(save_batch_context, context_s3_key, document)

    sent = await _post_once(context_s3_key, document, competitions)
    if competitions and sent:
        logger.info(
            "백엔드 전송 완료: %d건 (페이지 %d건, 이미지 추출 대기 %d건)",
            len(competitions),
            len(contexts),
            len(image_lines),
        )
    elif not competitions:
        logger.info(
            "백엔드로 바로 전송할 공모전이 없음 (페이지 %d건, 이미지 추출 대기 %d건)",
            len(contexts),
            len(image_lines),
        )

    source_states = _source_states(document)
    if source_states:
        await asyncio.to_thread(save_collector_state, source_states)
    document["failed"] = failed
    await _mark_processed(context_s3_key, document)
    _report_failures("텍스트", context_s3_key, failed)
    # 처리 완료 표시 후 기록해야 재처리 시 중복 기록되지 않음
    log_batch_usage(
        batch_output, contexts, "text", document.get("batch_id"), batch_created_at
    )

    return {
        "total": len(contexts),
        "sent": len(competitions) if sent else 0,
        "failed": len(failed),
        "backend_error": (document.get("backend_error") or {}).get("status_code"),
        "image_requests": len(image_lines),
        "image_batch_id": image_batch_id,
        "image_context_s3_key": image_context_s3_key,
        "context_s3_key": context_s3_key,
    }


def _typed_image_fields(fields: dict) -> dict:
    """S3에 문자열로 저장된 텍스트 단계 필드를 다시 파이썬 객체로 변환"""
    typed = _typed_prefilled({key: fields.get(key) for key in FIELDS_DESCRIPTION})
    typed["images"] = fields.get("images")
    typed["urls"] = fields.get("urls")
    return typed


def merge_image_batch_results(
    contexts: dict[str, dict],
    batch_output: str | Iterable[dict],
    failed: dict[str, str] | None = None,
) -> list[dict]:
    """텍스트 단계 필드에 이미지 배치 응답 중 값이 있는 필드만 덮어써 전송할 공모전 목록 반환

    - collector.py와 같이 이미지 추출이 실패해도 텍스트 단계 필드만으로 전송
    - 이미지로 새로 채운 값에 대해 텍스트 기준 필터링만 다시 적용
      (check_valid_activity_after_image는 사용하지 않음)
    """
    responses = {}
    for line in _iter_output_lines(batch_output):
        custom_id = line.get("custom_id")
        if custom_id not in contexts:
            logger.warning("이미지 컨텍스트에 없는 custom_id 응답 무시: %s", custom_id)
            continue
        responses[custom_id] = line

    competitions = []
    for custom_id, context in contexts.items():
        source_url = context.get("source_url")
        try:
            fields = _typed_image_fields(context["fields"])
            try:
                line = responses.get(custom_id)
                if line is None:
                    raise BatchResponseError("배치 응답 없음")
                image_fields = _parse_response_line(line, context["keys"])
                fields.update(
                    {
                        key: value
                        for key, value in image_fields.items()
                        if value is not None
                    }
                )
            except BatchResponseError as exc:
                logger.warning(
                    "이미지 응답 처리 실패, 텍스트 추출값만 전송: %s %s (%s)",
                    custom_id,
                    source_url,
                    exc,
                )

            check_valid_activity_after_text(fields)
            competitions.append(_finalize_competition(fields))
        except InvalidContestError as exc:
            logger.info("필터링됨: %s (%s)", source_url, exc)
        except Exception as exc:
            # 한 페이지 실패가 전체 처리를 중단시키지 않도록 제외 후 실패 목록에 기록
            logger.exception(
                "이미지 배치 결과 후처리 실패: %s %s", custom_id, source_url
            )
            _record_failure(failed, custom_id, exc)

    return competitions


async def _retry_image_fetch_failures(
    context_s3_key: str, document: dict, contexts: dict[str, dict], outputs: list[dict]
) -> set[str]:
    """이미지 로드 오류인 페이지를 base64 이미지로 다시 만들어 재시도 배치로 제출

    - base64 재시도 배치의 결과면 다시 재시도하지 않음 (텍스트 단계 값으로 전송)
    - 이전 처리에서 이미 제출했으면(이후 단계 실패로 재처리) 다시 제출하지 않음
    반환값: 재시도 배치로 넘겨 이번 전송에서 제외할 custom_id
    """
    if document.get("base64_retry"):
        return set()
    if document.get("base64_batch_id"):
        return set(document.get("base64_custom_ids", []))

    fetch_failed = {
        line["custom_id"]: contexts[line["custom_id"]]
        for line in outputs
        if line.get("custom_id") in contexts and is_image_fetch_error(line)
    }
    if not fetch_failed:
        return set()
    logger.warning(
        "이미지 로드 실패 %d건, base64로 재시도: %s",
        len(fetch_failed),
        ", ".join(fetch_failed),
    )

    retry_contexts, retry_lines = await build_base64_requests(fetch_failed)
    if not retry_lines:
        return set()
    batch_id, retry_context_key = await submit_base64_image_batch(
        document, context_s3_key, retry_contexts, retry_lines
    )
    # 이후 단계 실패로 재처리될 때 다시 제출하지 않도록 기록
    document["base64_batch_id"] = batch_id
    document["base64_context_s3_key"] = retry_context_key
    document["base64_custom_ids"] = list(retry_contexts)
    await asyncio.to_thread(save_batch_context, context_s3_key, document)
    return set(retry_contexts)


async def process_image_batch_results(
    batch_output: str | Iterable[dict],
    context_s3_key: str,
    batch_created_at: int | None = None,
) -> dict:
    """이미지 배치 응답을 이미지 컨텍스트와 합쳐 백엔드로 전송

    batch_output: 배치 출력 파일 내용(JSONL 문자열) 또는 줄 단위 dict 목록
    context_s3_key: 이미지 배치(또는 base64 재시도 배치) metadata의 context_s3_key
    batch_created_at: 배치 생성 시각(unix 초, 사용량 로그용)
    이미 처리 완료된 컨텍스트면 아무것도 하지 않음 (웹훅 중복 수신 대비)
    이미지 로드에 실패한 페이지는 base64 재시도 배치로 넘기고 이번 전송에서 제외
    (base64 재시도 배치에서 또 실패하면 텍스트 단계 값으로 전송)

    반환값: total(이미지 요청 페이지 수), sent(전송 건수), failed, backend_error,
        base64_retry_requests(base64로 재시도한 페이지 수), base64_batch_id, context_s3_key
    """
    document = await asyncio.to_thread(load_batch_context, context_s3_key)
    if document.get("processed_at"):
        logger.info("이미 처리된 이미지 배치 컨텍스트: %s", context_s3_key)
        return {"skipped": "already_processed", "context_s3_key": context_s3_key}
    contexts = document.get("contexts", {})
    outputs = list(_iter_output_lines(batch_output))

    # 이미지를 가져오지 못한 페이지는 base64 재시도 배치로 넘기고 이번 전송에서 제외
    retry_ids = await _retry_image_fetch_failures(
        context_s3_key, document, contexts, outputs
    )
    merge_contexts = {k: v for k, v in contexts.items() if k not in retry_ids}
    merge_outputs = [line for line in outputs if line.get("custom_id") not in retry_ids]

    failed: dict[str, str] = {}
    competitions = merge_image_batch_results(merge_contexts, merge_outputs, failed)

    sent = await _post_once(context_s3_key, document, competitions)
    if competitions and sent:
        logger.info(
            "이미지 단계 백엔드 전송 완료: %d건 (페이지 %d건)",
            len(competitions),
            len(contexts),
        )
    elif not competitions:
        logger.info("이미지 단계에서 전송할 공모전이 없음 (페이지 %d건)", len(contexts))
    document["failed"] = failed
    await _mark_processed(context_s3_key, document)
    _report_failures("이미지", context_s3_key, failed)
    log_batch_usage(
        outputs, contexts, "image", document.get("batch_id"), batch_created_at
    )

    return {
        "total": len(contexts),
        "sent": len(competitions) if sent else 0,
        "failed": len(failed),
        "backend_error": (document.get("backend_error") or {}).get("status_code"),
        "base64_retry_requests": len(retry_ids),
        "base64_batch_id": document.get("base64_batch_id"),
        "context_s3_key": context_s3_key,
    }


# 더 이상 진행되지 않는 실패 상태 (expired는 일부 요청 결과가 있을 수 있음)
_TERMINAL_FAILURE_STATUSES = ("failed", "expired", "cancelled")
# 완료되지 못한 배치를 같은 입력 파일로 다시 제출하는 최대 횟수
MAX_RESUBMITS = 1

_PROCESSORS = {
    "text": process_batch_results,
    "image": process_image_batch_results,
}


async def process_completed_batch(
    batch_id: str, request_type: BatchRequestType
) -> dict | None:
    """웹훅 라우트(/text, /images)에서 받은 배치 id를 종류에 맞는 결과 처리 함수로 실행

    웹훅은 프로젝트의 모든 배치 이벤트를 모든 엔드포인트로 보내므로,
    배치 metadata의 request_type이 이 라우트의 종류와 다르면 처리하지 않고 None 반환
    (request_type이 없는 배치는 이전에 제출된 텍스트 배치로 간주)

    완료되지 않고 종료된 배치(failed, expired, cancelled)는 _handle_unfinished_batch에서 처리
    """
    batch = await client.batches.retrieve(batch_id)
    metadata = batch.metadata or {}
    batch_type = metadata.get("request_type", "text")
    if batch_type != request_type:
        logger.debug("다른 종류의 배치 무시: %s (%s)", batch_id, batch_type)
        return None

    if batch.status not in ("completed", *_TERMINAL_FAILURE_STATUSES):
        logger.info(
            "진행 중인 %s 배치 무시: %s (%s)", request_type, batch_id, batch.status
        )
        return None

    context_s3_key = metadata.get("context_s3_key")
    if not context_s3_key:
        raise RuntimeError(f"배치 metadata에 context_s3_key가 없음: {batch_id}")

    lines: list[dict[str, Any]] = []
    for file_id in (batch.output_file_id, batch.error_file_id):
        if file_id:
            content = await client.files.content(file_id)
            lines.extend(_iter_output_lines(content.text))

    if batch.status != "completed":
        return await _handle_unfinished_batch(
            batch, request_type, context_s3_key, lines
        )
    return await _PROCESSORS[request_type](lines, context_s3_key, batch.created_at)


async def _handle_unfinished_batch(
    batch, request_type: BatchRequestType, context_s3_key: str, lines: list[dict]
) -> dict | None:
    """완료되지 못하고 종료된 배치(failed, expired, cancelled) 처리

    - MAX_RESUBMITS회까지는 같은 입력 파일로 재제출 (expired의 일부 결과는 버리고 전체 재요청)
    - 재제출 횟수 초과 시
        텍스트: 포기 (수집 상태가 갱신되지 않아 상태 기반 사이트는 다음 수집에서 재시도,
            시립대처럼 시간 구간으로 수집하는 사이트는 해당 구간 유실)
        이미지: 받은 결과만 반영하고 나머지는 텍스트 단계 값으로 전송
    - 버려지는 일부 결과도 토큰은 과금되므로 사용량 로그는 기록
    """
    logger.error(
        "완료되지 않은 %s 배치: %s (%s)", request_type, batch.id, batch.status
    )
    document = await asyncio.to_thread(load_batch_context, context_s3_key)
    if document.get("processed_at") or document.get("abandoned_at"):
        logger.info("이미 처리가 끝난 %s 배치 컨텍스트: %s", request_type, context_s3_key)
        return {"skipped": "already_processed", "context_s3_key": context_s3_key}
    if document.get("batch_id") not in (None, batch.id):
        # 웹훅 중복 수신: 이미 재제출해 문서의 batch_id가 새 배치로 바뀐 경우
        logger.info("이미 재제출된 %s 배치 이벤트 무시: %s", request_type, batch.id)
        return {"skipped": "already_resubmitted", "context_s3_key": context_s3_key}
    contexts = document.get("contexts", {})

    if document.get("resubmit_count", 0) < MAX_RESUBMITS:
        new_batch_id = await resubmit_batch(
            request_type, context_s3_key, document, batch.id, batch.status
        )
        log_batch_usage(lines, contexts, request_type, batch.id, batch.created_at)
        return {
            "resubmitted": new_batch_id,
            "previous_batch_id": batch.id,
            "status": batch.status,
            "context_s3_key": context_s3_key,
        }

    if request_type == "image":
        logger.error(
            "이미지 배치 재제출 횟수 초과, 텍스트 단계 값으로 전송: %s", context_s3_key
        )
        return await _PROCESSORS["image"](lines, context_s3_key, batch.created_at)

    logger.error(
        "텍스트 배치 재제출 횟수 초과, 처리 포기 (페이지 %d건): %s",
        len(contexts),
        context_s3_key,
    )
    document["abandoned_at"] = datetime.now(settings.TIMEZONE)
    await asyncio.to_thread(save_batch_context, context_s3_key, document)
    log_batch_usage(lines, contexts, request_type, batch.id, batch.created_at)
    return {"abandoned": batch.id, "status": batch.status, "context_s3_key": context_s3_key}

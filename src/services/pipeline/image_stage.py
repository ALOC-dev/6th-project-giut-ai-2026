"""이미지 배치 결과 처리: 텍스트 단계 필드에 이미지 추출값을 합쳐 백엔드 전송

- 이미지 로드에 실패한 페이지는 base64 재시도 배치(base64_retry)로 넘기고 이번 전송에서 제외
- base64 재시도 배치에서 또 실패하면 텍스트 단계 값으로 전송
"""

import asyncio
import logging
from typing import Iterable

from llm.prompts import FIELDS_DESCRIPTION
from services.batch.jobs import submit_base64_image_batch
from services.batch.output import (
    BatchResponseError,
    index_by_custom_id,
    is_image_fetch_error,
    iter_output_lines,
    log_batch_usage,
    parse_response_line,
)
from services.pipeline.base64_retry import build_base64_requests
from services.pipeline.finalize import (
    DATE_KEYS,
    ActivityFilteredError,
    describe_failures,
    deserialize_fields,
    ensure_valid_activity,
    finalize_competition,
    mark_processed,
    post_once,
    record_failure,
    report_failures,
    warn_suspicious_dates,
)
from storage.batch_context import load_batch_context, save_batch_context

logger = logging.getLogger(__name__)


def _deserialize_image_fields(fields: dict) -> dict:
    """S3에 문자열로 저장된 텍스트 단계 필드를 다시 파이썬 객체로 변환"""
    typed = deserialize_fields({key: fields.get(key) for key in FIELDS_DESCRIPTION})
    typed["images"] = fields.get("images")
    typed["urls"] = fields.get("urls")
    return typed


def merge_image_batch_results(
    page_contexts: dict[str, dict],
    batch_output: str | Iterable[dict],
    failed: dict[str, str] | None = None,
) -> list[dict]:
    """텍스트 단계 필드에 이미지 배치 응답 중 값이 있는 필드만 덮어써 전송할 공모전 목록 반환

    - 이미지 추출이 실패해도 텍스트 단계 필드만으로 전송
    - 이미지로 새로 채운 값에 대해 필터링 다시 적용
    """
    responses = index_by_custom_id(batch_output, page_contexts)

    competitions = []
    for custom_id, context in page_contexts.items():
        source_url = context.get("source_url")
        try:
            fields = _deserialize_image_fields(context["fields"])
            try:
                line = responses.get(custom_id)
                if line is None:
                    raise BatchResponseError("배치 응답 없음")
                image_fields = parse_response_line(line, context["keys"])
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

            # 날짜를 이미지에서 새로 채운 경우만 검사 (텍스트 단계 값은 이미 검사함)
            if any(key in DATE_KEYS for key in context["keys"]):
                warn_suspicious_dates(
                    fields, context.get("reference_date"), source_url
                )
            ensure_valid_activity(fields)
            competitions.append(finalize_competition(fields))
        except ActivityFilteredError as exc:
            logger.info("필터링됨: %s (%s)", source_url, exc)
        except Exception as exc:
            # 한 페이지 실패가 전체 처리를 중단시키지 않도록 제외 후 실패 목록에 기록
            logger.exception(
                "이미지 배치 결과 후처리 실패: %s %s", custom_id, source_url
            )
            record_failure(failed, custom_id, exc)

    return competitions


async def _retry_image_fetch_failures(
    context_s3_key: str, batch_doc: dict, page_contexts: dict[str, dict], outputs: list[dict]
) -> set[str]:
    """이미지 로드 오류인 페이지를 base64 이미지로 다시 만들어 재시도 배치로 제출

    - base64 재시도 배치의 결과면 다시 재시도하지 않음 (텍스트 단계 값으로 전송)
    - 이전 처리에서 이미 제출했으면(이후 단계 실패로 재처리) 다시 제출하지 않음
    반환값: 재시도 배치로 넘겨 이번 전송에서 제외할 custom_id
    """
    if batch_doc.get("base64_retry"):
        return set()
    if batch_doc.get("base64_batch_id"):
        return set(batch_doc.get("base64_custom_ids", []))

    fetch_failed = {
        line["custom_id"]: page_contexts[line["custom_id"]]
        for line in outputs
        if line.get("custom_id") in page_contexts and is_image_fetch_error(line)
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
        batch_doc, context_s3_key, retry_contexts, retry_lines
    )
    # 이후 단계 실패로 재처리될 때 다시 제출하지 않도록 기록
    batch_doc["base64_batch_id"] = batch_id
    batch_doc["base64_context_s3_key"] = retry_context_key
    batch_doc["base64_custom_ids"] = list(retry_contexts)
    await asyncio.to_thread(save_batch_context, context_s3_key, batch_doc)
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

    반환값: total(이미지 요청 페이지 수), sent(전송 건수), rejected(백엔드가 거부한 건수),
        failed(처리하지 못한 페이지 수), filtered(등록 기준에 맞지 않아 걸러진 페이지 수),
        failures(처리하지 못한 페이지들의 주소와 사유), backend_error,
        backend_response(백엔드 응답 status_code·body, 전송하지 않았으면 None),
        base64_retry_requests(base64로 재시도한 페이지 수), base64_batch_id,
        base64_context_s3_key, text_context_key(짝이 되는 텍스트 배치 컨텍스트 키), context_s3_key
    """
    batch_doc = await asyncio.to_thread(load_batch_context, context_s3_key)
    if batch_doc.get("processed_at"):
        logger.info("이미 처리된 이미지 배치 컨텍스트: %s", context_s3_key)
        return {"skipped": "already_processed", "context_s3_key": context_s3_key}
    page_contexts = batch_doc.get("contexts", {})
    outputs = list(iter_output_lines(batch_output))

    # 이미지를 가져오지 못한 페이지는 base64 재시도 배치로 넘기고 이번 전송에서 제외
    retry_ids = await _retry_image_fetch_failures(
        context_s3_key, batch_doc, page_contexts, outputs
    )
    merge_contexts = {k: v for k, v in page_contexts.items() if k not in retry_ids}
    merge_outputs = [line for line in outputs if line.get("custom_id") not in retry_ids]

    failed: dict[str, str] = {}
    competitions = merge_image_batch_results(merge_contexts, merge_outputs, failed)

    batch_doc["failed"] = failed
    sent = await post_once(context_s3_key, batch_doc, competitions)
    if competitions and sent:
        logger.info(
            "이미지 단계 백엔드 전송 완료: %d건 (페이지 %d건)",
            len(competitions),
            len(page_contexts),
        )
    elif not competitions:
        logger.info("이미지 단계에서 전송할 공모전이 없음 (페이지 %d건)", len(page_contexts))
    await mark_processed(context_s3_key, batch_doc)
    report_failures("이미지", context_s3_key, failed)
    log_batch_usage(
        outputs, page_contexts, "image", batch_doc.get("batch_id"), batch_created_at
    )

    return {
        "total": len(page_contexts),
        "sent": len(competitions) if sent else 0,
        "rejected": 0 if sent else len(competitions),
        "failed": len(failed),
        "filtered": len(merge_contexts) - len(competitions) - len(failed),
        "failures": describe_failures(page_contexts, failed),
        "backend_error": (batch_doc.get("backend_error") or {}).get("status_code"),
        "backend_response": batch_doc.get("backend_response"),
        "base64_retry_requests": len(retry_ids),
        "base64_batch_id": batch_doc.get("base64_batch_id"),
        "base64_context_s3_key": batch_doc.get("base64_context_s3_key"),
        "text_context_key": batch_doc.get("text_context_key"),
        "context_s3_key": context_s3_key,
    }

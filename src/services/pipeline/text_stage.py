"""텍스트 배치 결과 처리: 응답 병합·필터링 후 백엔드 전송, 남은 필드는 이미지 배치로 제출

S3 컨텍스트 문서를 불러와 custom_id별 context에 배치 응답 필드를 합친 뒤 필터링한다.
- 비어 있는 필드가 없거나 이미지가 없는 페이지: CompetitionBatchRequest 형식으로 바로 전송
- 비어 있는 필드가 있고 이미지가 있는 페이지: 이미지 필드 추출 배치로 제출
  → 이미지 배치 완료 후 image_stage.process_image_batch_results에서 합쳐 전송
"""

import asyncio
import logging
from typing import Iterable

from llm.prompts import FIELDS_DESCRIPTION
from services.batch.jobs import submit_image_batch
from services.batch.output import (
    BatchResponseError,
    index_by_custom_id,
    log_batch_usage,
    parse_response_line,
)
from services.batch.request_lines import image_request_line
from services.pipeline.finalize import (
    ActivityFilteredError,
    build_competition_fields,
    describe_failures,
    finalize_competition,
    mark_processed,
    post_once,
    record_failure,
    report_failures,
)
from storage.batch_context import load_batch_context, save_batch_context
from storage.collector_state import save_collector_state

logger = logging.getLogger(__name__)


def merge_text_batch_results(
    page_contexts: dict[str, dict],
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
    responses = index_by_custom_id(batch_output, page_contexts)

    competitions = []
    image_contexts = {}
    image_lines = []
    for custom_id, context in page_contexts.items():
        source_url = context.get("source_url")
        try:
            if context.get("has_text_request"):
                line = responses.get(custom_id)
                if line is None:
                    raise BatchResponseError("배치 응답 없음")
                context.update(parse_response_line(line, context["keys"]))
            fields = build_competition_fields(context)

            missing_keys = [key for key in FIELDS_DESCRIPTION if fields[key] is None]
            image_urls = fields.get("images") or []
            if missing_keys and image_urls:
                image_lines.append(
                    image_request_line(
                        custom_id,
                        image_urls,
                        missing_keys,
                        source_name=context["source"],
                        reference_date=context.get("reference_date"),
                    )
                )
                image_contexts[custom_id] = {
                    "source": context.get("source"),
                    "source_url": source_url,
                    "reference_date": context.get("reference_date"),
                    "fields": fields,
                    "keys": missing_keys,
                }
            else:
                competitions.append(finalize_competition(fields))
        except ActivityFilteredError as exc:
            # 등록 기준에 맞지 않는 활동은 정상 필터링이므로 traceback 없이 기록
            logger.info("필터링됨: %s (%s)", source_url, exc)
        except BatchResponseError as exc:
            logger.error("배치 응답 처리 실패: %s %s (%s)", custom_id, source_url, exc)
            record_failure(failed, custom_id, exc)
        except Exception as exc:
            # 한 페이지 실패가 전체 처리를 중단시키지 않도록 제외 후 실패 목록에 기록
            logger.exception("배치 결과 후처리 실패: %s %s", custom_id, source_url)
            record_failure(failed, custom_id, exc)

    return competitions, image_contexts, image_lines


async def process_text_batch_results(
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

    반환값: total(페이지 수), sent(전송 건수), rejected(백엔드가 거부한 건수),
        failed(처리하지 못한 페이지 수), filtered(등록 기준에 맞지 않아 걸러진 페이지 수),
        failures(처리하지 못한 페이지들의 주소와 사유), backend_error,
        backend_response(백엔드 응답 status_code·body, 전송하지 않았으면 None), image_requests(이미지 배치 요청 수),
        image_batch_id, image_context_s3_key, context_s3_key
    """
    batch_doc = await asyncio.to_thread(load_batch_context, context_s3_key)
    if batch_doc.get("processed_at"):
        logger.info("이미 처리된 텍스트 배치 컨텍스트: %s", context_s3_key)
        return {"skipped": "already_processed", "context_s3_key": context_s3_key}
    page_contexts = batch_doc.get("contexts", {})

    failed: dict[str, str] = {}
    competitions, image_contexts, image_lines = merge_text_batch_results(
        page_contexts, batch_output, failed
    )

    image_batch_id = batch_doc.get("image_batch_id")
    image_context_s3_key = batch_doc.get("image_context_s3_key")
    if image_lines and image_batch_id is None:
        image_batch_id, image_context_s3_key = await submit_image_batch(
            batch_doc, context_s3_key, image_contexts, image_lines
        )
        # 이후 단계 실패로 재처리될 때 이미지 배치를 다시 제출하지 않도록 기록
        batch_doc["image_batch_id"] = image_batch_id
        batch_doc["image_context_s3_key"] = image_context_s3_key
        batch_doc["image_custom_ids"] = list(image_contexts)
        await asyncio.to_thread(save_batch_context, context_s3_key, batch_doc)

    batch_doc["failed"] = failed
    sent = await post_once(context_s3_key, batch_doc, competitions)
    if competitions and sent:
        logger.info(
            "백엔드 전송 완료: %d건 (페이지 %d건, 이미지 추출 대기 %d건)",
            len(competitions),
            len(page_contexts),
            len(image_lines),
        )
    elif not competitions:
        logger.info(
            "백엔드로 바로 전송할 공모전이 없음 (페이지 %d건, 이미지 추출 대기 %d건)",
            len(page_contexts),
            len(image_lines),
        )

    source_states = batch_doc.get("source_states")
    if source_states:
        await asyncio.to_thread(save_collector_state, source_states)
    await mark_processed(context_s3_key, batch_doc)
    report_failures("텍스트", context_s3_key, failed)
    # 처리 완료 표시 후 기록해야 재처리 시 중복 기록되지 않음
    log_batch_usage(
        batch_output, page_contexts, "text", batch_doc.get("batch_id"), batch_created_at
    )

    return {
        "total": len(page_contexts),
        "sent": len(competitions) if sent else 0,
        "rejected": 0 if sent else len(competitions),
        "failed": len(failed),
        "filtered": (
            len(page_contexts) - len(competitions) - len(image_contexts) - len(failed)
        ),
        "failures": describe_failures(page_contexts, failed),
        "backend_error": (batch_doc.get("backend_error") or {}).get("status_code"),
        "backend_response": batch_doc.get("backend_response"),
        "image_requests": len(image_lines),
        "image_batch_id": image_batch_id,
        "image_context_s3_key": image_context_s3_key,
        "context_s3_key": context_s3_key,
    }

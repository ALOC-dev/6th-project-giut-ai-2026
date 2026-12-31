"""정기 수집 진입점: 등록된 사이트를 파싱해 텍스트 필드 추출 요청을 배치로 제출

- 사이트별 수집/요청 생성은 sources/, 여기서는 공통 흐름만 처리
- 배치 생성·컨텍스트 저장은 batch.jobs, 요청 줄 생성은 batch.request_lines
- 이미지 배치는 텍스트 결과 처리 후 pipeline.text_stage에서 제출
"""

import asyncio
from datetime import datetime, timedelta
import logging

from config.settings import settings
from services.batch.jobs import submit_batch
from services.batch.request_lines import text_request_line
from services.pipeline.text_stage import process_text_batch_results
from sources import SOURCES
from storage.batch_context import save_batch_context, text_batch_context_key
from storage.collector_state import load_collector_state, save_collector_state

logger = logging.getLogger(__name__)

COLLECT_INTERVAL = timedelta(hours=12)  # EventBridge가 서울 기준 00시, 12시에 호출


async def _collect_all(
    start: datetime, end: datetime, saved_states: dict
) -> tuple[list[tuple[str, dict]], dict, list[str]]:
    """등록된 사이트를 동시에 수집

    한 사이트가 실패해도 나머지 사이트는 계속 처리하며,
    실패한 사이트의 수집 상태는 갱신하지 않음 (다음 수집에서 같은 위치부터 재시도)

    반환값: ((사이트 이름, 페이지) 목록, 사이트별 갱신된 수집 상태, 사이트·게시물별 실패 내용)
    """
    names = list(SOURCES)
    results = await asyncio.gather(
        *(SOURCES[name].collect(start, end, saved_states.get(name)) for name in names),
        return_exceptions=True,
    )

    pages = []
    new_states = {}
    failures = []
    for name, result in zip(names, results):
        if isinstance(result, BaseException):
            logger.error("%s 수집 실패", name, exc_info=result)
            failures.append(f"{name}: 사이트 수집 실패 ({result!r})")
            continue
        failures.extend(f"{name}: {text}" for text in SOURCES[name].collect_failures)
        source_pages, state = result
        pages.extend((name, page) for page in source_pages)
        if state is not None:
            new_states[name] = state
    return pages, new_states, failures


async def run_scheduled_collection(run_at: datetime) -> dict:
    """등록된 사이트를 파싱해 텍스트 필드 추출 요청을 배치로 제출

    run_at: 이번 수집 예정 시각 (EventBridge Scheduler의 scheduled-time, 시간대 포함)
    각 사이트는 [run_at - COLLECT_INTERVAL, run_at) 구간 또는 저장된 수집 상태를 기준으로 수집
    (예: 시립대는 피드별 마지막 수집 시각 이후, 콘테스트코리아는 목록별 마지막 str_no 이후)

    S3 컨텍스트 문서({prefix}/{end(KST) YYYYMMDDTHHMM}.json) 구성:
        window_start, window_end: 수집 구간
        source_states: 사이트별 갱신된 수집 상태 (배치 결과 처리 성공 후 저장할 것)
        batch_id, input_file_id: 제출한 배치 정보 (요청이 없으면 None)
        batch_create_started_at: 배치 생성 직전 시각 (batch_id를 기록하면 삭제, 재시도 시 목록 반영 대기 기준)
        contexts: custom_id별 결과 처리에 필요한 페이지 정보 (source: 사이트 이름)
            (has_text_request가 False면 배치 결과 없이 이미지 추출 단계로 넘겨야 함)
            reference_date: 연도 없는 날짜를 해석하는 기준일(게시일, 없으면 수집일 YYYY-MM-DD)
            Enum은 value, 날짜는 ISO 문자열로 저장됨
        결과 처리 단계에서 추가: backend_sent_at, sent_count(전송 건수), image_batch_id,
            image_context_s3_key, image_custom_ids(이미지 단계로 넘긴 페이지), failed(custom_id별 실패 사유), processed_at,
            resubmit_count, previous_batches(재제출 전 배치), abandoned_at(재제출 후에도 실패),
            pending_resubmit_of(재제출 배치 생성 중 표시, 완료되면 삭제), backend_error,
            backend_response(백엔드 응답 status_code·body, 거부된 경우 주소별 결과 servers),
            backend_accepted(전송을 받은 백엔드 주소별 응답), unsent_competitions(백엔드가 거부해 수동 재전송이 필요한 목록),
            unsent_servers(그 목록을 받지 않아 재전송할 백엔드 주소)

    반환값: batch_id, input_file_id, context_s3_key, source_states,
        collected(수집한 페이지 수), collect_failures(사이트·게시물별 수집 실패 내용),
        processed(텍스트 요청 없이 바로 결과 처리한 경우 그 결과, 아니면 None)
    """
    if run_at.utcoffset() is None:
        raise ValueError("run_at에 시간대 정보 없음")
    end = run_at
    start = end - COLLECT_INTERVAL
    saved_states = await asyncio.to_thread(load_collector_state)

    pages, new_states, failures = await _collect_all(start, end, saved_states)

    # 게시일을 알 수 없는 페이지는 수집일을 기준일로 사용
    collected_date = end.astimezone(settings.TIMEZONE).date()
    page_contexts = {}
    lines = []
    for index, (name, page) in enumerate(pages):
        try:
            source = SOURCES[name]
            custom_id, context, page_text = source.build_request(index, page)
            # 연도 없는 날짜 해석 기준 (이미지 단계에서도 같은 값 사용)
            context["reference_date"] = (
                source.posted_date(page) or collected_date
            ).isoformat()
            line = None
            if page_text is not None:
                line = text_request_line(
                    custom_id,
                    page_text,
                    context["keys"],
                    source_name=name,
                    reference_date=context["reference_date"],
                )
        except Exception as exc:
            # 한 페이지 실패가 전체 배치를 중단시키지 않도록 로그만 남기고 제외
            logger.exception("배치 요청 생성 실패: %s", page.get("source_url"))
            failures.append(
                f"{name}: 배치 요청 생성 실패: {page.get('source_url')} ({exc!r})"
            )
            continue
        if custom_id in page_contexts:
            logger.warning("중복 custom_id 제외: %s", custom_id)
            continue
        context["source"] = name
        context["has_text_request"] = line is not None
        page_contexts[custom_id] = context
        if line is not None:
            lines.append(line)

    context_s3_key = text_batch_context_key(end)
    batch_doc = {
        "window_start": start,
        "window_end": end,
        "source_states": new_states,
        "batch_id": None,
        "input_file_id": None,
        "contexts": page_contexts,
    }

    processed = None
    if lines:
        await submit_batch("text", lines, context_s3_key, batch_doc)
    else:
        logger.info("배치로 보낼 텍스트 추출 요청이 없음 (페이지 %d건)", len(page_contexts))
        await asyncio.to_thread(save_batch_context, context_s3_key, batch_doc)
    logger.info(
        "배치 컨텍스트 저장 완료: s3://%s/%s",
        settings.BATCH_CONTEXT_S3_BUCKET,
        context_s3_key,
    )

    if not lines and page_contexts:
        # 배치가 없으면 웹훅이 오지 않으므로 파서 값만으로 바로 결과 처리
        # (현재는 summary를 항상 요청하므로 발생하지 않지만, 처리 누락·수집 상태 정체 방지용)
        processed = await process_text_batch_results([], context_s3_key)
    elif not pages and new_states:
        # 결과 처리 단계가 실행되지 않으므로 여기서 저장 (파싱에 실패한 게시물의 재시도 횟수 유지)
        # 페이지가 있는데 요청 생성에 모두 실패했으면 저장하지 않아 다음 수집에서 다시 시도
        await asyncio.to_thread(save_collector_state, new_states)

    return {
        "batch_id": batch_doc["batch_id"],
        "input_file_id": batch_doc["input_file_id"],
        "context_s3_key": context_s3_key,
        "source_states": new_states,
        "collected": len(pages),
        "collect_failures": failures,
        "processed": processed,
    }

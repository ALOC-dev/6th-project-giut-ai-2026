"""Lambda 진입점

처리하는 이벤트
1. EventBridge 정기 호출 → 시립대/콘테스트코리아 파싱 후 텍스트 추출 배치 제출
   - EventBridge 규칙(cron): {"source": "aws.events", "time": "..."} 의 time 사용
   - EventBridge Scheduler: 대상 Input을 {"scheduled_time": "<aws.scheduler.scheduled-time>"}로 설정
2. API Gateway POST /webhook/openai/text, /images → 서명 검증 후 결과 처리를 비동기 호출로 넘기고 바로 200
3. 자기 자신 비동기 호출 {"task": "process_batch", ...} → 배치 결과 처리
   (실패 시 예외 전파 → Lambda 비동기 재시도)
"""

import asyncio
from datetime import datetime
import logging

from api.batch_task import is_batch_task_event, run_batch_task
from api.webhook import handle_webhook, is_api_gateway_event
from config.settings import PIPELINE_REQUIRED_SETTINGS, settings
from services.pipeline.collection import run_scheduled_collection
from storage.log_store import flush_logs

# Lambda 런타임이 루트 로거에 핸들러를 달아 두므로 레벨만 지정
logging.getLogger().setLevel(logging.INFO)
logger = logging.getLogger(__name__)

# AsyncOpenAI(httpx) 커넥션 풀은 생성된 이벤트 루프에 묶이므로
# 호출마다 asyncio.run()으로 새 루프를 만들지 않고 warm start 간 같은 루프를 재사용
_loop = asyncio.new_event_loop()
asyncio.set_event_loop(_loop)


def _is_schedule_event(event: dict) -> bool:
    return (
        event.get("source") in ("aws.events", "aws.scheduler")
        or "scheduled_time" in event
    )


def _scheduled_time(event: dict) -> datetime:
    """EventBridge 이벤트에서 수집 예정 시각(서울 시간)을 꺼냄"""
    value = event.get("scheduled_time") or event.get("time")
    if not value:
        raise ValueError(f"EventBridge 이벤트에 예정 시각이 없음: {event}")
    run_at = datetime.fromisoformat(value)
    if run_at.utcoffset() is None:
        raise ValueError(f"예정 시각에 시간대가 없음: {value}")
    return run_at.astimezone(settings.TIMEZONE)


def lambda_handler(event: dict, lambda_context) -> dict:
    try:
        if _is_schedule_event(event):
            run_at = _scheduled_time(event)
            # 배치를 제출한 뒤에 설정 누락으로 결과 처리가 실패하지 않도록 수집 전에 검사
            settings.require(*PIPELINE_REQUIRED_SETTINGS)
            logger.info("정기 수집 시작: %s", run_at.isoformat())
            return _loop.run_until_complete(run_scheduled_collection(run_at))

        if is_api_gateway_event(event):
            return _loop.run_until_complete(handle_webhook(event, lambda_context))

        if is_batch_task_event(event):
            return _loop.run_until_complete(run_batch_task(event, lambda_context))

        raise ValueError(f"처리할 수 없는 이벤트: {event}")
    finally:
        flush_logs()

"""웹훅 수신과 배치 결과 처리를 분리하는 Lambda 자기 자신 비동기 호출

- 웹훅: 서명 검증 후 enqueue_batch_task()로 처리 요청만 넘기고 바로 200 응답
  (API Gateway 29초 제한, 응답 지연으로 인한 OpenAI 웹훅 재전송·동시 처리 방지)
- 처리: Lambda가 {"task": "process_batch", ...} 이벤트로 다시 호출되어 process_completed_batch 실행
  실패 시 예외를 전파해 Lambda 비동기 재시도(기본 2회), 끝까지 실패하면 on-failure destination/DLQ로 전달
  성공하면 반환값(backend_response 포함)이 on-success destination(SNS → 이메일·SQS)으로 전달

필요한 권한: Lambda 실행 역할에 자기 자신에 대한 lambda:InvokeFunction
"""

from datetime import datetime, timedelta
import json
import logging
import os

import boto3
from botocore.config import Config

from common.types import BatchRequestType
from config.settings import PIPELINE_REQUIRED_SETTINGS, settings
from llm.batch_webhooks import BATCH_WEBHOOK_PATHS
from services.pipeline.dispatcher import process_completed_batch

logger = logging.getLogger(__name__)

BATCH_TASK = "process_batch"

# 웹훅 응답 경로에서 호출되므로 API Gateway 제한(29초)보다 충분히 짧게 설정
_lambda_client = boto3.client(
    "lambda",
    region_name=settings.AWS_REGION,
    config=Config(connect_timeout=5, read_timeout=10, retries={"max_attempts": 2}),
)


def is_batch_task_event(event: dict) -> bool:
    return event.get("task") == BATCH_TASK


def _function_name(lambda_context) -> str:
    """호출 중인 함수 ARN(별칭·버전 포함) 우선, 없으면 런타임 환경변수의 함수 이름"""
    name = getattr(lambda_context, "invoked_function_arn", None) or os.environ.get(
        "AWS_LAMBDA_FUNCTION_NAME"
    )
    if not name:
        raise RuntimeError("자기 자신을 호출할 Lambda 함수 이름을 알 수 없음")
    return name


def enqueue_batch_task(
    lambda_context, batch_id: str, request_type: BatchRequestType, event_id: str | None
) -> None:
    """배치 결과 처리를 비동기 Lambda 호출로 넘김 (실패 시 예외 전파 → 웹훅 500 → OpenAI 재전송)"""
    payload = {
        "task": BATCH_TASK,
        "batch_id": batch_id,
        "request_type": request_type,
        "webhook_event_id": event_id,
    }
    response = _lambda_client.invoke(
        FunctionName=_function_name(lambda_context),
        InvocationType="Event",
        Payload=json.dumps(payload).encode("utf-8"),
    )
    status_code = response.get("StatusCode")
    if status_code != 202:
        raise RuntimeError(f"배치 처리 비동기 호출 실패 ({status_code}): {batch_id}")
    logger.info("%s 배치 처리 요청: %s (웹훅 %s)", request_type, batch_id, event_id)


def _invocation_deadline(lambda_context) -> datetime | None:
    """이 Lambda 실행이 제한시간으로 강제 종료되는 시각 (컨텍스트가 없으면 None)"""
    get_remaining = getattr(lambda_context, "get_remaining_time_in_millis", None)
    if get_remaining is None:
        return None
    return datetime.now(settings.TIMEZONE) + timedelta(milliseconds=get_remaining())


async def run_batch_task(event: dict, lambda_context=None) -> dict | None:
    """비동기 호출된 배치 결과 처리 실행 (예외는 그대로 전파해 Lambda 재시도에 맡김)

    lambda_context: Lambda 컨텍스트 (실행 종료 시각을 처리 잠금 만료 시각으로 사용)
    """
    batch_id = event.get("batch_id")
    request_type = event.get("request_type")
    if not batch_id or request_type not in BATCH_WEBHOOK_PATHS:
        raise ValueError(f"잘못된 배치 처리 이벤트: {event}")
    # 설정 누락은 처리 도중(백엔드 전송 등)이 아니라 시작 전에 원인이 드러나도록 먼저 검사
    settings.require(*PIPELINE_REQUIRED_SETTINGS)
    logger.info(
        "%s 배치 처리 시작: %s (웹훅 %s)",
        request_type,
        batch_id,
        event.get("webhook_event_id"),
    )
    return await process_completed_batch(
        batch_id, request_type, lock_expires_at=_invocation_deadline(lambda_context)
    )

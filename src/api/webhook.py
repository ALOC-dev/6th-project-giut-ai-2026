"""API Gateway로 들어온 OpenAI 배치 완료 웹훅(/webhook/openai/text, /images) 처리

- 경로로 요청 종류(text/image)를 정하고, 종류별 서명 시크릿으로 웹훅 서명을 검증
- batch.* 이벤트면 결과 처리를 Lambda 비동기 호출로 넘기고 바로 200 응답 (api/batch_task.py)
- 비동기 호출 요청이 실패하면 500을 반환해 OpenAI가 재전송하도록 함

API Gateway REST API(v1)와 HTTP API(v2) 프록시 이벤트 형식을 모두 지원
"""

import base64
import json
import logging
from typing import Any

from openai import InvalidWebhookSignatureError

from common.types import BatchRequestType
from config.settings import (
    PIPELINE_REQUIRED_SETTINGS,
    MissingSettingsError,
    settings,
)
from api.batch_task import enqueue_batch_task
from llm import openai_client
from llm.batch_webhooks import BATCH_WEBHOOK_PATHS

logger = logging.getLogger(__name__)


def _webhook_secret(request_type: BatchRequestType) -> str | None:
    return {
        "text": settings.OPENAI_WEBHOOK_SECRET_TEXT,
        "image": settings.OPENAI_WEBHOOK_SECRET_IMAGE,
    }[request_type]


def is_api_gateway_event(event: dict) -> bool:
    """API Gateway 프록시 통합 이벤트인지 (v1: httpMethod, v2: rawPath)"""
    return "requestContext" in event and ("httpMethod" in event or "rawPath" in event)


def _path(event: dict) -> str:
    return (event.get("rawPath") or event.get("path") or "").rstrip("/")


def _method(event: dict) -> str:
    method = event.get("httpMethod")
    if method is None:
        method = event.get("requestContext", {}).get("http", {}).get("method", "")
    return method.upper()


def _body(event: dict) -> str:
    """서명 검증은 원문 그대로 해야 하므로 파싱하지 않은 문자열로 반환"""
    body = event.get("body") or ""
    if event.get("isBase64Encoded"):
        body = base64.b64decode(body).decode("utf-8")
    return body


def _response(status_code: int, body: dict[str, Any]) -> dict:
    return {
        "statusCode": status_code,
        "headers": {"Content-Type": "application/json"},
        "body": json.dumps(body, ensure_ascii=False, default=str),
    }


def match_route(path: str) -> BatchRequestType | None:
    """요청 경로에 맞는 배치 종류 (스테이지 접두사(/prod 등)가 붙어도 매칭)"""
    for request_type, route_path in BATCH_WEBHOOK_PATHS.items():
        if path.endswith(route_path):
            return request_type
    return None


async def handle_webhook(event: dict, lambda_context=None) -> dict:
    """API Gateway 이벤트를 처리해 프록시 응답(dict) 반환

    lambda_context: Lambda 컨텍스트 (비동기 호출할 자기 자신의 함수 ARN 확인용)
    """
    path = _path(event)
    request_type = match_route(path)
    if request_type is None:
        return _response(404, {"error": f"not found: {path}"})
    if _method(event) != "POST":
        return _response(405, {"error": "method not allowed"})

    secret = _webhook_secret(request_type)
    if not secret:
        logger.error("%s 웹훅 서명 시크릿이 설정되지 않음", request_type)
        return _response(500, {"error": "webhook secret not configured"})

    try:
        webhook_event = openai_client.client.webhooks.unwrap(
            _body(event), event.get("headers") or {}, secret=secret
        )
    except (InvalidWebhookSignatureError, ValueError) as exc:
        # ValueError: 서명 헤더 누락 등
        logger.warning("웹훅 서명 검증 실패: %s (%s)", path, exc)
        return _response(401, {"error": "invalid signature"})

    if not webhook_event.type.startswith("batch."):
        logger.info("배치 외 웹훅 이벤트 무시: %s", webhook_event.type)
        return _response(200, {"ignored": webhook_event.type})

    batch_id = webhook_event.data.id
    try:
        # 결과 처리(비동기 호출)에 필요한 설정이 없으면 넘기지 않고 500 → 설정 후 OpenAI 재전송으로 처리
        # (넘긴 뒤 실패하면 Lambda 재시도 2회 후 실패 알림(SNS)만 남아 수동 재처리가 필요함)
        settings.require(*PIPELINE_REQUIRED_SETTINGS)
    except MissingSettingsError as exc:
        logger.error("%s 배치 처리 불가: %s (%s)", request_type, exc, batch_id)
        return _response(500, {"error": "settings not configured", "batch_id": batch_id})
    try:
        enqueue_batch_task(lambda_context, batch_id, request_type, webhook_event.id)
    except Exception:
        logger.exception("%s 배치 처리 요청 실패: %s", request_type, batch_id)
        return _response(
            500, {"error": "failed to enqueue batch processing", "batch_id": batch_id}
        )

    return _response(
        200,
        {
            "event_id": webhook_event.id,
            "event_type": webhook_event.type,
            "batch_id": batch_id,
            "queued": True,
        },
    )

"""배치 완료 알림용 OpenAI 웹훅 엔드포인트 등록

OpenAI 웹훅은 배치별로 URL을 지정할 수 없고 프로젝트 단위로 엔드포인트를 등록한다.
따라서 요청 종류(text/image)별 엔드포인트를 등록하되, 등록된 모든 엔드포인트가
프로젝트의 모든 batch.* 이벤트를 받으므로 수신 측에서 배치 metadata의 request_type으로
자기 종류의 배치인지 확인해야 한다. (웹훅 payload에는 배치 id(data.id)만 포함됨)
"""

import logging
from typing import Literal

from src.config.settings import settings
from src.llm.openai_client import client

logger = logging.getLogger(__name__)

BatchRequestType = Literal["text", "image"]

BATCH_WEBHOOK_EVENTS = [
    "batch.completed",
    "batch.failed",
    "batch.expired",
    "batch.cancelled",
]
BATCH_WEBHOOK_PATHS: dict[BatchRequestType, str] = {
    "text": "/webhook/openai/text",
    "image": "/webhook/openai/images",
}


def batch_webhook_url(request_type: BatchRequestType) -> str | None:
    """LAMBDA_API_GATEWAY_URL 기준 웹훅 주소 (설정되지 않았으면 None)"""
    base_url = (settings.LAMBDA_API_GATEWAY_URL or "").strip().rstrip("/")
    if not base_url:
        return None
    return base_url + BATCH_WEBHOOK_PATHS[request_type]


async def ensure_batch_webhook(request_type: BatchRequestType) -> str | None:
    """요청 종류별 웹훅 엔드포인트가 등록되어 있는지 확인하고 없으면 등록

    - 같은 URL의 엔드포인트가 있으면 batch.* 이벤트 구독만 보완
    - 실패해도 배치 제출은 계속되어야 하므로 예외 시 무시하고 None 반환
      (웹훅이 없어도 batch_id로 결과를 조회할 수 있음)

    반환값: 웹훅 엔드포인트 id
    """
    url = batch_webhook_url(request_type)
    if url is None:
        logger.warning(
            "LAMBDA_API_GATEWAY_URL이 설정되지 않아 %s 배치 웹훅을 등록하지 않음",
            request_type,
        )
        return None

    try:
        async for endpoint in client.webhooks.list():
            if endpoint.url.rstrip("/") != url:
                continue
            if set(BATCH_WEBHOOK_EVENTS) - set(endpoint.event_types):
                await client.webhooks.update(
                    endpoint.id,
                    event_types=sorted(
                        set(endpoint.event_types) | set(BATCH_WEBHOOK_EVENTS)
                    ),
                )
                logger.info("배치 웹훅 이벤트 구독 보완: %s (%s)", endpoint.id, url)
            return endpoint.id

        endpoint = await client.webhooks.create(
            name=f"batch-{request_type}",
            url=url,
            event_types=BATCH_WEBHOOK_EVENTS,
        )
        # 서명 시크릿은 생성 시에만 반환되므로 로그에 남기지 않고 대시보드에서 재발급해 설정
        logger.warning(
            "배치 웹훅 엔드포인트 새로 등록됨: %s (%s) - 서명 시크릿은 대시보드에서 재발급해 수신 측에 설정할 것",
            endpoint.id,
            url,
        )
        return endpoint.id
    except Exception:
        logger.exception("배치 웹훅 등록 실패: %s", url)
        return None

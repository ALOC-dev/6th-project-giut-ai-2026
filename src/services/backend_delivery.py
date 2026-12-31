"""COMPETITIONS_API_URL에 지정된 모든 백엔드에 동시에 전송하고 결과를 하나로 합침

백엔드 이전 기간처럼 여러 곳에 함께 보내야 할 때를 위한 것으로, 주소별 처리는 이 모듈에만 있음
(파이프라인은 합친 결과인 DeliveryResult만 사용)
한 곳만 쓰게 되면 COMPETITIONS_API_URL에서 나머지 주소를 빼면 되고 코드는 바꾸지 않아도 됨
"""

import asyncio
from dataclasses import dataclass

import requests

from config.settings import settings
from services.backend_client import (
    is_permanent_error,
    post_competitions,
    summarize_response,
)


@dataclass
class DeliveryResult:
    """모든 백엔드의 전송 결과를 합친 것 (모두 받았으면 error가 None)"""

    servers: dict[str, int | str]  # 주소별 상태 코드 (응답을 받지 못했으면 예외 이름)
    response: dict | None = None  # 모두 받았을 때 첫 번째 주소의 응답 (summarize_response 형식)
    error: Exception | None = None  # 대표 실패 (재시도로 해결될 수 있는 실패를 우선)

    @property
    def is_rejected(self) -> bool:
        """남은 실패가 모두 다시 보내도 결과가 같은 거부(400, 422 등)인지"""
        return _is_rejection(self.error)


async def deliver_competitions(
    competitions: list[dict], accepted: dict[str, dict]
) -> DeliveryResult:
    """아직 받지 않은 모든 백엔드에 전송 (한 곳이 실패해도 나머지는 끝까지 전송)

    accepted: 이미 받은 백엔드의 주소별 응답. 여기 있는 주소에는 다시 보내지 않으며,
        이번에 받은 곳을 추가하므로 호출한 쪽에서 저장해 두면 재시도 때 이어서 전송됨
    """
    urls = settings.competitions_api_urls
    pending = [url for url in urls if url not in accepted]
    outcomes = await asyncio.gather(
        *(
            asyncio.to_thread(post_competitions, competitions, settings.X_AI_API_KEY, url)
            for url in pending
        ),
        return_exceptions=True,
    )

    errors: dict[str, Exception] = {}
    for url, outcome in zip(pending, outcomes):
        if isinstance(outcome, requests.Response):
            accepted[url] = summarize_response(outcome)
        elif isinstance(outcome, Exception):
            errors[url] = outcome
        else:
            # gather가 함께 모은 CancelledError 등은 전송 실패가 아니므로 그대로 전파
            raise outcome

    servers = {
        url: _describe_error(errors[url]) if url in errors else accepted[url]["status_code"]
        for url in urls
    }
    if errors:
        # 거부가 아닌 실패(False)가 앞에 오므로, 하나라도 있으면 재시도 대상이 됨
        return DeliveryResult(servers, error=min(errors.values(), key=_is_rejection))
    return DeliveryResult(servers, response=accepted[urls[0]])


def _is_rejection(error: Exception | None) -> bool:
    return isinstance(error, requests.HTTPError) and is_permanent_error(error)


def _describe_error(error: Exception) -> int | str:
    response = getattr(error, "response", None)
    if response is not None:
        return response.status_code
    return f"실패 ({type(error).__name__})"

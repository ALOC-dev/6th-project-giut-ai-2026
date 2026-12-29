"""수집 사이트 공통 인터페이스

새 사이트를 추가할 때는 Source를 상속한 클래스를 sources/<사이트>.py에 만든 후
sources/__init__.py의 SOURCES에 등록
"""

from abc import ABC, abstractmethod
from collections.abc import Sequence
from datetime import date, datetime
from typing import Any
from urllib.parse import urlparse

from llm.prompts import CONTEST_PROMPTS, PromptSet


class Source(ABC):
    # custom_id 접두사이자 배치 컨텍스트의 source 값, 수집 상태 저장 키 (배포 후 변경 금지)
    name: str
    # 이 사이트 게시물로 판단할 도메인 (하위 도메인 포함)
    hostnames: tuple[str, ...] = ()

    # 사용할 프롬프트/캐시 키 묶음 (llm/prompts.py의 PromptSet 중 선택)
    prompts: PromptSet = CONTEST_PROMPTS

    # 마지막 collect()에서 건너뛴 피드·게시물의 실패 내용 (실패 알림용, collect() 시작 시 새로 만듦)
    collect_failures: Sequence[str] = ()

    def matches_url(self, url: str) -> bool:
        hostname = (urlparse(url).hostname or "").lower()
        return any(
            hostname == host or hostname.endswith("." + host) for host in self.hostnames
        )

    @abstractmethod
    async def collect(
        self, start: datetime, end: datetime, state: Any
    ) -> tuple[list[dict], Any]:
        """새 게시물을 파싱해 (페이지 목록, 갱신된 수집 상태) 반환

        state: S3에 저장된 이 사이트의 수집 상태 (저장된 값이 없으면 None)
        갱신된 상태는 배치 결과 처리가 성공한 뒤에 저장됨
        시간 구간만으로 수집하는 사이트는 상태로 None 반환
        일부만 실패해 예외 없이 계속하는 경우 실패 내용을 self.collect_failures에 기록
        """

    def posted_date(self, page: dict) -> date | None:
        """게시일(KST): 연도 없는 날짜를 해석하는 기준일로 사용 (알 수 없으면 None → 수집일 사용)"""
        return None

    @abstractmethod
    def build_request(self, index: int, page: dict) -> tuple[str, dict, str | None]:
        """페이지 1건의 (custom_id, context, LLM에 보낼 본문 텍스트) 생성

        context에는 source_url, images, urls, keys(LLM에 요청할 필드)를 포함하고
        파서가 이미 채운 필드는 prefilled로 보관
        텍스트 추출 요청이 필요 없으면 본문 텍스트로 None 반환
        """

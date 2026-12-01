"""수집 사이트 레지스트리

새 사이트 추가: sources/<사이트>.py에 Source 하위 클래스를 만들고 아래 SOURCES에 등록
"""

from sources.base import Source
from sources.contest_korea import ContestKoreaSource
from sources.uos import UosSource

SOURCES: dict[str, Source] = {
    source.name: source for source in (UosSource(), ContestKoreaSource())
}


def get_source(name: str) -> Source:
    """배치 컨텍스트의 source 값으로 사이트 조회 (등록되지 않은 이름이면 KeyError)"""
    return SOURCES[name]


def find_source_by_url(url: str) -> Source | None:
    """게시물 URL의 도메인으로 사이트 조회 (등록된 사이트가 아니면 None)"""
    return next((s for s in SOURCES.values() if s.matches_url(url)), None)

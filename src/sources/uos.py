"""서울시립대 공지 (일반/학사 공지 RSS)"""

import asyncio
from datetime import date, datetime
from email.utils import parsedate_to_datetime
import logging
from typing import Any

from common.types import UrlType
from config.settings import settings
from llm.prompts import FIELD_DESCRIPTIONS, UOS_PROMPTS
from parsers.uos_rss_parser import parse_uos_rss
from sources.base import Source
from utils.official_url import (
    UOS_HOSTNAME,
    pick_official_url,
    plain_text_to_link_blocks,
)

logger = logging.getLogger(__name__)

UOS_RSS_GENERAL = "https://www.uos.ac.kr/rss/gBoard.do"
UOS_RSS_HAKSA = "https://www.uos.ac.kr/rss/hBoard.do"
# 이름은 수집 상태의 저장 키로 쓰이므로 배포 후 변경 금지
UOS_RSS_FEEDS = {"general": UOS_RSS_GENERAL, "haksa": UOS_RSS_HAKSA}
# 수집 상태에서 이미 수집한 게시물을 보관하는 키 ({게시물 URL: 게시 시각})
COLLECTED_KEY = "collected"


def _published_at(page: dict) -> datetime | None:
    """RSS 게시 시각 (시간대가 없으면 KST로 간주, 읽을 수 없으면 None)"""
    published_date = page.get("published_date", "")
    try:
        try:
            published_at = parsedate_to_datetime(published_date)
        except ValueError:
            published_at = datetime.fromisoformat(published_date)
    except (TypeError, ValueError):
        logger.warning("시립대 RSS 게시일을 읽을 수 없음: %r", published_date)
        return None

    if published_at.tzinfo is None:
        published_at = published_at.replace(tzinfo=settings.TIMEZONE)
    return published_at


def _published_in_range(page: dict, start: datetime, end: datetime) -> bool:
    """게시 시각이 [start, end) 범위에 속하는지 확인"""
    published_at = _published_at(page)
    return published_at is not None and start <= published_at < end


def _collected_pages(state) -> dict[str, str]:
    """이전 수집에서 다른 피드로 이미 수집한 게시물 ({게시물 URL: 게시 시각})"""
    saved = state.get(COLLECTED_KEY) if isinstance(state, dict) else None
    return dict(saved) if isinstance(saved, dict) else {}


def _collect_from(state, feed_name: str, start: datetime) -> datetime:
    """피드를 어디서부터 수집할지: 저장된 시각(그 전까지 수집 완료)과 이번 구간 시작 중 이른 쪽"""
    saved = state.get(feed_name) if isinstance(state, dict) else None
    try:
        collected_until = datetime.fromisoformat(saved)
    except (TypeError, ValueError):
        return start
    if collected_until.utcoffset() is None:
        return start
    return min(collected_until, start)


class UosSource(Source):
    name = "uos"
    hostnames = (UOS_HOSTNAME,)
    prompts = UOS_PROMPTS

    async def collect(
        self, start: datetime, end: datetime, state
    ) -> tuple[list[dict], dict[str, Any]]:
        """[start, end) 사이에 게시된 시립대 공지 파싱 (일반/학사 공지 중복 제거)

        수집 상태: {피드 이름: 이 시각 전까지 수집 완료 (ISO 형식), COLLECTED_KEY: 이미 수집한 게시물}
        실패한 피드는 시각을 진행하지 않아 다음 수집에서 누락된 구간부터 다시 수집
        (RSS에 남아 있는 최근 게시물만 복구 가능)
        이때 성공한 피드에서 이미 수집한 게시물이 다시 들어오지 않도록, 다시 수집할 구간의 게시물을 보관
        """
        self.collect_failures = []
        feeds = await asyncio.gather(
            *(asyncio.to_thread(parse_uos_rss, url) for url in UOS_RSS_FEEDS.values()),
            return_exceptions=True,
        )
        pages = {}
        new_state: dict[str, Any] = {}
        collected = _collected_pages(state)
        for (name, feed_url), feed in zip(UOS_RSS_FEEDS.items(), feeds):
            collect_from = _collect_from(state, name, start)
            if isinstance(feed, Exception):
                logger.error("시립대 RSS 파싱 실패: %s (%r)", feed_url, feed)
                self.collect_failures.append(
                    f"RSS 파싱 실패, 다음 수집에서 {collect_from:%Y-%m-%d %H:%M} 게시물부터 "
                    f"재시도: {feed_url} ({feed!r})"
                )
                new_state[name] = collect_from.isoformat()
                continue
            new_state[name] = end.isoformat()
            for page in feed:
                url = page["source_url"]
                if url not in collected and _published_in_range(
                    page, collect_from, end
                ):
                    pages.setdefault(url, page)

        collected.update(
            (url, _published_at(page).isoformat()) for url, page in pages.items()
        )
        # 모든 피드가 수집을 마친 시각 이전의 게시물은 다시 수집되지 않으므로 보관하지 않음
        collected_until = min(map(datetime.fromisoformat, new_state.values()))
        collected = {
            url: published_at
            for url, published_at in collected.items()
            if datetime.fromisoformat(published_at) >= collected_until
        }
        if collected:
            new_state[COLLECTED_KEY] = collected
        return list(pages.values()), new_state

    def posted_date(self, page: dict) -> date | None:
        published_at = _published_at(page)
        return (
            published_at.astimezone(settings.TIMEZONE).date() if published_at else None
        )

    def build_request(self, index: int, page: dict) -> tuple[str, dict, str]:
        custom_id = f"{self.name}-{index}"
        page_text = page["title"] + "\n" + page["body"]
        # 제목은 RSS피드에서 이미 제공하므로 추출할 키에서 제외
        keys = [key for key in FIELD_DESCRIPTIONS if key != "title"]

        context = {
            "source_url": page["source_url"],
            "title": page["title"],
            "images": page["images"],
            "urls": [
                {"type": UrlType.SOURCE_ORIGINAL, "url": page["source_url"]},
                {
                    "type": UrlType.OFFICIAL,
                    "url": pick_official_url(
                        plain_text_to_link_blocks(page_text), page["source_url"]
                    ),
                },
            ],
            "keys": keys,
        }
        return custom_id, context, page_text

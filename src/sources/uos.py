"""서울시립대 공지 (일반/학사 공지 RSS)"""

import asyncio
from datetime import datetime
from email.utils import parsedate_to_datetime
import logging

from config.constants import UOS_HOSTNAME, UrlType
from config.settings import settings
from llm.prompts import FIELDS_DESCRIPTION, UOS_IMAGE_PROMPT, UOS_TEXT_PROMPT
from parsers.uos_rss_parser import parse_uos_rss
from sources.base import Source
from utils.official_url import filter_official_url, plain_text_to_link_blocks

logger = logging.getLogger(__name__)

UOS_RSS_GENERAL = "https://www.uos.ac.kr/rss/gBoard.do"
UOS_RSS_HAKSA = "https://www.uos.ac.kr/rss/hBoard.do"
UOS_RSS_FEEDS = (UOS_RSS_GENERAL, UOS_RSS_HAKSA)


def _published_in_range(page: dict, start: datetime, end: datetime) -> bool:
    """게시 시각이 [start, end) 범위에 속하는지 확인"""
    published_date = page.get("published_date", "")
    try:
        try:
            published_at = parsedate_to_datetime(published_date)
        except ValueError:
            published_at = datetime.fromisoformat(published_date)
    except (TypeError, ValueError):
        logger.warning("시립대 RSS 게시일을 읽을 수 없음: %r", published_date)
        return False

    if published_at.tzinfo is None:
        published_at = published_at.replace(tzinfo=settings.TIMEZONE)
    return start <= published_at < end


class UosSource(Source):
    name = "uos"
    hostnames = (UOS_HOSTNAME,)
    text_prompt = UOS_TEXT_PROMPT
    image_prompt = UOS_IMAGE_PROMPT

    @property
    def text_cache_key(self) -> str | None:
        return settings.UOS_TEXT_CACHE_KEY

    @property
    def image_cache_key(self) -> str | None:
        return settings.UOS_IMAGE_CACHE_KEY

    async def collect(self, start: datetime, end: datetime, state) -> tuple[list[dict], None]:
        """[start, end) 사이에 게시된 시립대 공지 파싱 (일반/학사 공지 중복 제거)"""
        feeds = await asyncio.gather(
            *(asyncio.to_thread(parse_uos_rss, url) for url in UOS_RSS_FEEDS),
            return_exceptions=True,
        )
        pages = {}
        for feed_url, feed in zip(UOS_RSS_FEEDS, feeds):
            if isinstance(feed, Exception):
                logger.error("시립대 RSS 파싱 실패: %s (%r)", feed_url, feed)
                continue
            for page in feed:
                if _published_in_range(page, start, end):
                    pages.setdefault(page["source_url"], page)
        return list(pages.values()), None

    def build_request(self, index: int, page: dict) -> tuple[str, dict, str]:
        custom_id = f"{self.name}-{index}"
        page_text = page["title"] + "\n" + page["body"]
        # 제목은 RSS피드에서 이미 제공하므로 추출할 키에서 제외
        keys = [key for key in FIELDS_DESCRIPTION if key != "title"]

        context = {
            "source_url": page["source_url"],
            "title": page["title"],
            "images": page["images"],
            "urls": [
                {"type": UrlType.SOURCE_ORIGINAL, "url": page["source_url"]},
                {
                    "type": UrlType.OFFICIAL,
                    "url": filter_official_url(
                        plain_text_to_link_blocks(page_text), page["source_url"]
                    ),
                },
            ],
            "keys": keys,
        }
        return custom_id, context, page_text

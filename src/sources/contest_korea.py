"""콘테스트코리아 (공모전/대회, 대외활동 목록)"""

import asyncio
from datetime import date, datetime
import logging
from typing import Any
from urllib.parse import parse_qs, urljoin, urlparse

from bs4 import BeautifulSoup
import requests

from config.settings import settings
from llm.prompts import FIELD_DESCRIPTIONS
from parsers.contest_korea_parser import parse_contest_korea
from sources.base import Source

logger = logging.getLogger(__name__)

CONTEST_LIST = "https://www.contestkorea.com/sub/list.php?int_gbn=1"  # 공모전/대회
ACTIVITY_LIST = "https://www.contestkorea.com/sub/list.php?int_gbn=2"  # 대외활동
SCAN_LIMIT = 30  # 각 목록 앞 30개에서 새 게시물만 선택
# 상세 페이지 파싱을 시도하는 최대 수집 횟수 (첫 수집 포함, 삭제된 글 등을 계속 재시도하지 않도록 제한)
MAX_DETAIL_ATTEMPTS = 3
# 수집 상태에서 파싱에 실패한 게시물을 보관하는 키 ({상세 URL: 지금까지 실패한 횟수})
FAILED_PAGES_KEY = "failed_pages"
FILTERS = {  # 공모전 검색 조건
    "Txt_sortkey": "a.int_sort",
    "Txt_sortword": "desc",
    "Txt_code1[0]": "26",  # 누구나
    "Txt_code1[1]": "30",  # 대학생
    "Txt_code1[2]": "76",  # 대학원생
    "Txt_code1[3]": "59",  # 해당자
    "Txt_area[0]": "75",  # 전국
    "Txt_area[1]": "97",  # 온라인
    "Txt_area[2]": "31",  # 서울
}

LISTS = {
    "contest": CONTEST_LIST,
    "activity": ACTIVITY_LIST,
}


def contest_korea_str_no(url: str) -> int | None:
    """상세 URL의 str_no(YYYYMMDD + 일련번호)를 정수로 반환"""
    str_no = parse_qs(urlparse(url).query).get("str_no", [""])[0]
    return int(str_no) if str_no.isdigit() else None


async def _contest_korea_detail_urls(list_url: str, last_str_no: int) -> list[str]:
    """목록에서 str_no가 last_str_no보다 큰 게시물의 상세 URL 반환"""
    page_url = list_url.split("?", maxsplit=1)[0]
    int_gbn = parse_qs(urlparse(list_url).query)["int_gbn"][0]
    first_page = True
    detail_urls = []
    seen_urls = set()
    scanned_entries = 0

    while page_url and scanned_entries < SCAN_LIMIT:
        response = await asyncio.to_thread(
            requests.get,
            page_url,
            params=({"int_gbn": int_gbn, **FILTERS} if first_page else None),
            headers={"User-Agent": "Mozilla/5.0"},
            timeout=30,
        )
        response.raise_for_status()
        first_page = False
        soup = BeautifulSoup(response.content, "html.parser")
        entries = soup.select(".list_style_2 .title a[href*='str_no=']")
        if not entries:
            break

        # 사이트의 목록 순서는 게시일 순서가 아니므로 오래된 글이 나와도 SCAN_LIMIT 범위 내에서 계속 확인
        candidates = entries[: SCAN_LIMIT - scanned_entries]
        scanned_entries += len(candidates)
        for entry in candidates:
            url = urljoin(response.url, entry["href"])
            str_no = contest_korea_str_no(url)
            if str_no is None:
                logger.warning("콘테스트코리아 게시물 번호를 읽을 수 없음: %s", url)
                continue

            if str_no > last_str_no and url not in seen_urls:
                seen_urls.add(url)
                detail_urls.append(url)

        if scanned_entries >= SCAN_LIMIT:
            break

        current_page = int(parse_qs(urlparse(response.url).query).get("page", ["1"])[0])
        next_page = None
        for link in soup.select(".pagination a[href]"):
            candidate = urljoin(response.url, link["href"])
            if parse_qs(urlparse(candidate).query).get("page") == [
                str(current_page + 1)
            ]:
                next_page = candidate
                break
        page_url = next_page

    return detail_urls


def _today() -> date:
    return datetime.now(settings.TIMEZONE).date()


def _last_str_nos(state, window_start: datetime) -> dict[str, int]:
    """저장된 목록별 마지막 str_no (값이 없으면 수집 구간 시작일 0번부터 수집)"""
    default = int(window_start.strftime("%Y%m%d") + "0000")
    saved = state if isinstance(state, dict) else {}
    return {
        name: int(saved[name]) if str(saved.get(name, "")).isdigit() else default
        for name in LISTS
    }


def _failed_pages(state) -> dict[str, int]:
    """이전 수집에서 파싱에 실패해 다시 시도할 게시물 ({상세 URL: 실패 횟수})"""
    saved = state.get(FAILED_PAGES_KEY) if isinstance(state, dict) else None
    return dict(saved) if isinstance(saved, dict) else {}


class ContestKoreaSource(Source):
    name = "contest_korea"
    hostnames = ("contestkorea.com",)

    async def collect(
        self, start: datetime, end: datetime, state
    ) -> tuple[list[dict], dict[str, Any]]:
        """목록별 마지막 str_no 이후 게시물과 이전에 실패한 게시물의 상세 페이지 파싱

        수집 상태: {목록 이름: 마지막으로 수집한 str_no, FAILED_PAGES_KEY: 다시 시도할 게시물}
        str_no는 실패한 게시물도 지나가므로 따로 보관해 MAX_DETAIL_ATTEMPTS회까지 다음 수집에서 재시도
        """
        self.collect_failures = []
        last_str_nos = _last_str_nos(state, start)
        names = list(LISTS)
        url_lists = await asyncio.gather(
            *(
                _contest_korea_detail_urls(LISTS[name], last_str_nos[name])
                for name in names
            )
        )
        new_state: dict[str, Any] = {
            name: max(
                [last_str_nos[name], *(contest_korea_str_no(url) for url in urls)]
            )
            for name, urls in zip(names, url_lists)
        }
        previous_failures = _failed_pages(state)
        detail_urls = list(
            dict.fromkeys(
                [*previous_failures, *(url for urls in url_lists for url in urls)]
            )
        )

        pages = []
        failed_pages = {}
        for url in detail_urls:
            try:
                page = await asyncio.to_thread(parse_contest_korea, url)
            except Exception as exc:
                logger.exception("콘테스트코리아 상세 페이지 파싱 실패: %s", url)
                attempts = previous_failures.get(url, 0) + 1
                if attempts < MAX_DETAIL_ATTEMPTS:
                    failed_pages[url] = attempts
                    next_step = "다음 수집에서 재시도"
                else:
                    next_step = "재시도 중단"
                self.collect_failures.append(
                    f"상세 페이지 파싱 실패 {attempts}/{MAX_DETAIL_ATTEMPTS}, "
                    f"{next_step}: {url} ({exc!r})"
                )
                continue
            page["source_url"] = url
            pages.append(page)
        if failed_pages:
            new_state[FAILED_PAGES_KEY] = failed_pages
        return pages, new_state

    def posted_date(self, page: dict) -> date | None:
        """str_no 앞 8자리(YYYYMMDD)가 게시일

        형식이 다르거나(날짜 8자리 + 일련번호가 아님) 오늘(KST) 이후 날짜면 None (수집일을 기준일로 사용)
        """
        source_url = page["source_url"]
        str_no = contest_korea_str_no(source_url)
        if str_no is None or len(str(str_no)) <= 8:
            logger.warning(
                "콘테스트코리아 게시일을 str_no에서 읽을 수 없음: %s", source_url
            )
            return None
        try:
            posted = datetime.strptime(str(str_no)[:8], "%Y%m%d").date()
        except ValueError:
            logger.warning(
                "콘테스트코리아 str_no의 날짜가 올바르지 않음: %s", source_url
            )
            return None
        if posted > _today():
            logger.warning(
                "콘테스트코리아 게시일이 미래 날짜임 (%s): %s", posted, source_url
            )
            return None
        return posted

    def build_request(self, index: int, page: dict) -> tuple[str, dict, str | None]:
        """파서가 이미 채운 필드는 prefilled로 보관하고, 비어 있는 필드만 LLM에 요청

        본문 텍스트가 없거나 비어 있는 필드가 없으면 텍스트 요청 없음
        """
        custom_id = f"{self.name}-{contest_korea_str_no(page['source_url']) or index}"
        keys = [key for key in FIELD_DESCRIPTIONS if page.get(key) is None]

        context = {
            "source_url": page["source_url"],
            "prefilled": {
                key: page.get(key) for key in FIELD_DESCRIPTIONS if key not in keys
            },
            "images": [page["main_image_link"], *page["detail_image_links"]],
            "urls": page["urls"],
            "keys": keys,
        }
        text = page.get("full_text") if keys else None
        return custom_id, context, text or None

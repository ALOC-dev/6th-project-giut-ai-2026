"""상세 페이지 링크 중 주최사 공식 홈페이지를 고르는 공통 유틸 (여러 수집 사이트에서 사용)"""

import re
from urllib.parse import urlparse

SNS_DOMAINS = {
    "instagram.com",
    "facebook.com",
    "fb.com",
    r"^x.com",
    ".x.com",
    "twitter.com",
    "blog.naver.com",
    "band.us",
    "youtube.com",
    "youtu.be",
    "pinterest.com",
    "pin.it",
    "kakao.com",
    "tistory.com",
    "google.com",
    r"^naver.com",
    "naver.me",
    "openstreetmap.org",  # 이벤터스
    "stibee.com",  # 이벤터스
    "catchsecu.com",  # 이벤터스
}

APPLY_PATH_KEYWORDS = {
    "form",
    "forms",
    "apply",
    "application",
    "register",
    "registration",
}

OFFICIAL_PAGE_KEYWORDS = {
    "홈페이지",
    "주최사",
    "공고",
    "바로가기",
    "공식",
    "모집",
    "상세",
    "자세",
}

IRRELEVANT_KEYWORDS = {
    "지원",
    "신청",
    "접수",
    "첨부",
    "파일",
    r"오시는\s길",
    *SNS_DOMAINS,
    *APPLY_PATH_KEYWORDS,
}

UOS_HOSTNAME = "uos.ac.kr"  # 학교 공지
CAMPUSPICK_HOSTNAME = "campuspick.com"  # 캠퍼스픽
DACON_HOSTNAME = "dacon.io"  # 데이콘
DAKER_HOSTNAME = "daker.ai"  # 데이커


def normalize_hostname(url: str) -> str:
    """도메인 비교를 위해 호스트를 소문자로 바꾸고 선행 www. 제거"""
    return (urlparse(url).hostname or "").lower().removeprefix("www.").strip()


def filter_official_url(blocks: list[dict], source_url: str) -> str | None:
    """링크 목록 중 주최사 공식 홈페이지를 찾아 반환 (연관 공모전, 신청 폼, 주최사 SNS 등 제외)"""
    candidate_urls = []
    source_domain = normalize_hostname(source_url)

    for block in blocks:
        url = block["url"]
        domain = normalize_hostname(url)
        if re.search(domain, source_domain) or re.search(source_domain, domain):
            # 같은 도메인(연관공모전, 공모전 사이트 자체 게시판 페이지 등) 제외
            if domain == UOS_HOSTNAME or source_domain == UOS_HOSTNAME:
                if domain == source_domain:
                    continue  # UOS 공지는 도메인 완전 일치할 경우에만 제외
            elif domain == CAMPUSPICK_HOSTNAME:
                if url.find("linkclick") == -1:
                    continue  # 캠퍼스픽 redirect 경로는 포함
            else:
                continue
        if (source_domain == DACON_HOSTNAME and domain == DAKER_HOSTNAME) or (
            source_domain == DAKER_HOSTNAME and domain == DACON_HOSTNAME
        ):
            continue  # 데이콘-데이커 (연관 플랫폼) 필터링

        if any(re.search(sns, normalize_hostname(url)) for sns in SNS_DOMAINS):
            continue  # SNS 주소 제외
        if any(re.search(keyword, url) for keyword in APPLY_PATH_KEYWORDS):
            continue  # 신청폼 주소 제외

        has_official_keyword = any(
            re.search(keyword, block["text"]) for keyword in OFFICIAL_PAGE_KEYWORDS
        )
        has_official_inline_keyword = any(
            re.search(keyword, block["line"]) for keyword in OFFICIAL_PAGE_KEYWORDS
        )
        has_official_context_keyword = any(
            re.search(keyword, block["context"]) for keyword in OFFICIAL_PAGE_KEYWORDS
        )

        has_irrelevant_keyword = any(
            re.search(keyword, block["text"]) for keyword in IRRELEVANT_KEYWORDS
        )
        has_irrelevant_inline_keyword = any(
            re.search(keyword, block["line"]) for keyword in IRRELEVANT_KEYWORDS
        )
        has_irrelevant_context_keyword = any(
            re.search(keyword, block["context"]) for keyword in IRRELEVANT_KEYWORDS
        )

        if (
            has_irrelevant_keyword
            or (not has_official_keyword and has_irrelevant_inline_keyword)
            or (
                not has_official_keyword
                and not has_irrelevant_inline_keyword
                and has_irrelevant_context_keyword
            )
        ):
            # irrelevant 키워드가 있으면 추출하지 않음(a 태그 자체 텍스트 -> 해당 라인의 텍스트 -> 이전 문맥 순으로 비교)
            continue

        candidate_level = (
            1
            if has_official_keyword
            else (
                2
                if has_official_inline_keyword
                else (3 if has_official_context_keyword else 4)
            )
        )

        candidate_urls.append({"url": url, "candidate_level": candidate_level})

    for level in range(1, 5):
        result = list(
            {url["url"] for url in candidate_urls if url["candidate_level"] == level}
        )
        if result:
            break

    if len(result) == 0:
        return None
    elif len(result) > 1:
        result = sorted(result, key=len)
    return result[0]


def plain_text_to_link_blocks(full_text: str) -> list[dict]:
    """<a> 태그가 없는 상세정보 텍스트에서 HTTPS URL 포맷을 찾아 주변 문맥이 될 수 있는 텍스트와 함께 반환"""
    blocks = []
    for line in full_text.split("\n"):
        urls_iter = {
            *re.finditer(
                r"(https?:\/\/)(?:[\w-]+\.)+[\w-]+(?::\d+)?(?:[\/?#][^\s]*)?", line
            ),
        }
        next_idx = 0
        for i in sorted(urls_iter, key=lambda i: i.start()):
            start, end = i.span()
            blocks.append(
                {
                    "url": line[start:end].strip(),
                    "text": line[next_idx:start].strip(),
                    "line": line,
                    "context": "",
                }
            )
            next_idx = end
    return blocks

"""상세 페이지 링크 중 주최사 공식 홈페이지 선택"""

import pytest

from utils.official_url import (
    filter_official_url,
    normalize_hostname,
    plain_text_to_link_blocks,
)

UOS_URL = "https://www.uos.ac.kr/korNotice/view.do?seq=1"


def _pick(text: str, source_url: str = UOS_URL) -> str | None:
    return filter_official_url(plain_text_to_link_blocks(text), source_url)


def test_normalize_hostname():
    assert normalize_hostname("https://WWW.Example.COM/path") == "example.com"
    assert normalize_hostname("not a url") == ""


def test_plain_text_to_link_blocks_splits_urls_with_preceding_text():
    line = "참고 https://a.example.com 및 https://b.example.com/x?y=1"
    blocks = plain_text_to_link_blocks(f"첫 줄\n{line}")

    assert blocks == [
        {"url": "https://a.example.com", "text": "참고", "line": line, "context": ""},
        {
            "url": "https://b.example.com/x?y=1",
            "text": "및",
            "line": line,
            "context": "",
        },
    ]


def test_no_links_returns_none():
    assert _pick("링크 없는 공지") is None


def test_official_keyword_has_priority():
    text = "문의 https://other.example.net\n홈페이지: https://contest.example.org"
    assert _pick(text) == "https://contest.example.org"


def test_shortest_url_wins_within_same_priority():
    text = "홈페이지 https://a.example.com/long/path\n공식 https://b.example.com"
    assert _pick(text) == "https://b.example.com"


@pytest.mark.parametrize(
    "text",
    [
        "https://www.instagram.com/contest",  # SNS
        "https://youtu.be/abc",  # SNS
        "https://forms.gle/abc",  # 신청 폼
        "https://example.com/apply/1",  # 신청 경로
        "첨부파일 https://files.example.com/doc",  # 링크 앞 텍스트에 제외 키워드
    ],
)
def test_irrelevant_links_are_excluded(text):
    assert _pick(text) is None


def test_irrelevant_link_falls_back_to_other_candidate():
    text = "첨부파일 https://files.example.com/doc\n문의 https://contest.example.org"
    assert _pick(text) == "https://contest.example.org"


def test_same_site_links_are_excluded():
    source = "https://www.contestkorea.com/sub/view.php?str_no=1"
    assert _pick("https://www.contestkorea.com/sub/view.php?str_no=2", source) is None


def test_uos_excludes_only_exact_domain():
    assert _pick("https://www.uos.ac.kr/other") is None
    # 학교 하위 도메인(학과·사업단 등)은 공식 페이지 후보로 유지
    assert _pick("https://biz.uos.ac.kr/notice") == "https://biz.uos.ac.kr/notice"


def test_campuspick_keeps_only_redirect_links():
    source = "https://www.campuspick.com/contest/view?id=1"
    redirect = "https://www.campuspick.com/linkclick?url=official"
    assert _pick(redirect, source) == redirect
    assert _pick("https://www.campuspick.com/contest/view?id=2", source) is None


@pytest.mark.parametrize(
    "source, link",
    [
        ("https://dacon.io/competitions/1", "https://daker.ai/x"),
        ("https://daker.ai/competitions/1", "https://dacon.io/x"),
    ],
)
def test_dacon_daker_links_are_excluded(source, link):
    assert _pick(link, source) is None

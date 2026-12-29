import pytest
import requests

from parsers import uos_rss_parser

FEED_URL = "https://www.uos.ac.kr/rss/gBoard.do"
SSO_URL = "https://www.uos.ac.kr/exsignon/sso/sso_index.jsp"
RSS = """<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0"><channel><title>공지</title>
<item>
<title>AI &amp;amp; SW 공모전</title>
<link>https://www.uos.ac.kr/korNotice/view.do?seq=1</link>
<description><![CDATA[<p>본문</p><img src="https://file.uos.ac.kr/a.png">]]></description>
<pubDate>2026-12-29 17:32:52</pubDate>
</item>
</channel></rss>"""
SSO_HTML = """<html>
<head>
    <meta charset="UTF-8">
    <title>Redirecting...</title>
</head>
<body></body></html>"""


@pytest.fixture
def server(monkeypatch):
    """requests의 리다이렉트 처리는 그대로 두고 전송만 대체 (URL → (상태 코드, 본문))"""
    pages = {}

    def send(self, request, **kwargs):
        status_code, body = pages[request.url]
        response = requests.Response()
        response.status_code = status_code
        response._content = body.encode("utf-8")
        response.url = request.url
        response.request = request
        response.raw = None
        if status_code == 301:
            response.headers["Location"] = SSO_URL
        return response

    monkeypatch.setattr(requests.adapters.HTTPAdapter, "send", send)
    monkeypatch.setattr(requests.sessions, "extract_cookies_to_jar", lambda *args: None)
    pages[SSO_URL] = (200, SSO_HTML)
    return pages


@pytest.mark.parametrize("status_code", [200, 301])
def test_reads_feed_from_first_response(server, status_code):
    """SSO 페이지로 리다이렉트되어도 첫 응답에 담긴 RSS를 읽음"""
    server[FEED_URL] = (status_code, RSS)

    (page,) = uos_rss_parser.parse_uos_rss(FEED_URL)

    assert page == {
        "title": "AI & SW 공모전",
        "source_url": "https://www.uos.ac.kr/korNotice/view.do?seq=1",
        "body": "본문",
        "published_date": "2026-12-29 17:32:52",
        "images": ["https://file.uos.ac.kr/a.png"],
    }


@pytest.mark.parametrize(
    "status_code, body", [(301, ""), (200, SSO_HTML), (200, "<html></html>")]
)
def test_response_without_feed_is_an_error(server, status_code, body):
    server[FEED_URL] = (status_code, body)
    with pytest.raises(ValueError, match=rf"RSS 피드 파싱 오류 \(HTTP {status_code}\)"):
        uos_rss_parser.parse_uos_rss(FEED_URL)


def test_http_error_is_raised(server):
    server[FEED_URL] = (503, "")
    with pytest.raises(requests.HTTPError):
        uos_rss_parser.parse_uos_rss(FEED_URL)

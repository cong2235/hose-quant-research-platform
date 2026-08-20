"""Phase G (mo rong tin tuc): VnExpress Kinh Doanh qua RSS - bao pho thong lon nhat VN
(FPT so huu), KHAC han cafef.py (chi dua tin tai chinh/thi truong) - kha nang cao dua
ca tin dang "khung hoang thuong hieu/khach hang phan nan" ma cafef khong dua (vd xac
nhan thuc te: PNJ hien 0 tin trong he thong du chi co 7/43 ma co tin, phan lon la tin
tai chinh thuan tuy - can nguon pho thong hon de bat duoc loai tin nay).

Da xac nhan thuc te (2026-07-29) truoc khi viet: https://vnexpress.net/rss/kinh-doanh.rss
la RSS chuan (<item><title>/<link>/<pubDate>/<description></item>), pubDate dang RFC822
("Wed, 29 Jul 2026 19:06:40 +0700") - parse duoc bang email.utils.parsedate_to_datetime
(thu vien chuan), KHONG can them dependency (khac cafef.py can BeautifulSoup vi la
HTML tho, RSS o day la XML co cau truc san)."""

import re
from datetime import datetime
from email.utils import parsedate_to_datetime
from xml.etree import ElementTree

import httpx

RSS_URL = "https://vnexpress.net/rss/kinh-doanh.rss"
SOURCE_NAME = "vnexpress"

_HEADERS = {"User-Agent": "Mozilla/5.0 (compatible; stockdata-research-bot/0.1)"}
_HTML_TAG_RE = re.compile(r"<[^>]+>")


def _clean_description(raw: str | None) -> str:
    # <description> RSS cua VnExpress boc san 1 the <img> + doan tom tat trong HTML -
    # bo the HTML don gian bang regex (noi dung don gian, khong can BeautifulSoup).
    if not raw:
        return ""
    return _HTML_TAG_RE.sub("", raw).strip()


def _parse_pubdate(raw: str | None) -> datetime | None:
    if not raw:
        return None
    try:
        return parsedate_to_datetime(raw)
    except (TypeError, ValueError):
        return None


async def fetch_articles(limit: int = 30) -> list[dict]:
    async with httpx.AsyncClient(headers=_HEADERS, timeout=15.0) as client:
        resp = await client.get(RSS_URL)
        resp.raise_for_status()
        xml_bytes = resp.content

    # Dung resp.content (bytes) chu KHONG phai resp.text (str) - XML co khai bao
    # <?xml encoding="UTF-8"?>, ElementTree.fromstring se loi "Unicode strings with
    # encoding declaration are not supported" neu truyen str da decode san.
    root = ElementTree.fromstring(xml_bytes)
    articles: list[dict] = []
    for item in root.iter("item"):
        title = (item.findtext("title") or "").strip()
        url = (item.findtext("link") or "").strip()
        published_at = _parse_pubdate(item.findtext("pubDate"))
        if not title or not url or published_at is None:
            continue

        articles.append(
            {
                "url": url,
                "source": SOURCE_NAME,
                "title": title,
                "body": _clean_description(item.findtext("description")),
                "published_at": published_at,
            }
        )
        if len(articles) >= limit:
            break

    return articles

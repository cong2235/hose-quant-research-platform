"""Parser cho trang tin chung khoan CafeF. Cau truc HTML co the doi theo thoi gian -
neu crawler dot nhien tra ve 0 tin, kiem tra lai selector o day truoc tien.

Da xac nhan thuc te (2026-07-23): da so bai dung <span class="time time-ago" data-time=...>,
chi vai bai "noi bat" dau trang dung <p class="time" data-time=...> - phai khop ca 2. Ngoai ra
trang nay thinh thoang bi loi typo lap so ngay (vd "223/07/2026" thay vi "23/07/2026"), nen
parse bang regex + tu sua thay vi strp      time cung nhac de tranh rot mat ca bai vi 1 ky tu du."""

import re
from datetime import datetime

import httpx
from bs4 import BeautifulSoup

BASE_URL = "https://cafef.vn"
LISTING_URL = f"{BASE_URL}/thi-truong-chung-khoan.chn"
SOURCE_NAME = "cafef"

_HEADERS = {"User-Agent": "Mozilla/5.0 (compatible; stockdata-research-bot/0.1)"}

_TIME_RE = re.compile(r"(\d{1,3})/(\d{1,2})/(\d{4})\s*-\s*(\d{1,2}):(\d{2})")


def _parse_time(raw: str) -> datetime | None:
    m = _TIME_RE.search(raw.strip())
    if m is None:
        return None
    day_str, month, year, hour, minute = m.groups()
    day = int(day_str[-2:])  # sua loi typo lap so tren trang (vd "223" -> 23)
    try:
        return datetime(int(year), int(month), day, int(hour), int(minute))
    except ValueError:
        return None


async def fetch_articles(limit: int = 30) -> list[dict]:
    async with httpx.AsyncClient(headers=_HEADERS, timeout=15.0) as client:
        resp = await client.get(LISTING_URL)
        resp.raise_for_status()
        html = resp.text

    soup = BeautifulSoup(html, "html.parser")
    articles: list[dict] = []
    seen_urls: set[str] = set()

    for node in soup.select('div[role="article"]'):
        time_tag = node.select_one("p.time[data-time], span.time[data-time]")
        if time_tag is None:
            continue  # bo qua muc "Doc nhieu" khong co timestamp
        published_at = _parse_time(time_tag["data-time"])
        if published_at is None:
            continue

        headline = node.select_one("h2 a, h3 a")
        if headline is None:
            continue
        href = headline.get("href", "")
        if not href:
            continue
        url = href if href.startswith("http") else BASE_URL + href
        if url in seen_urls:
            continue
        seen_urls.add(url)

        sapo = node.select_one("p.sapo")
        body = sapo.get_text(strip=True) if sapo else ""

        articles.append(
            {
                "url": url,
                "source": SOURCE_NAME,
                "title": headline.get_text(strip=True),
                "body": body,
                "published_at": published_at,
            }
        )
        if len(articles) >= limit:
            break

    return articles

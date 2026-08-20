"""Nguon E1 (Phase E, roadmap D-F): cong bo thong tin (bao cao tai chinh) chinh thuc
tu cac doanh nghiep niem yet - tong hop qua API cua CafeF, KHONG phai tin tuc binh
thuong nhu news/sources/cafef.py (nguon do la trang tin thi truong chung khoan chung).

Da xac nhan thuc te (2026-07-29) truoc khi viet: hsx.vn/hnx.vn la SPA render bang JS,
khong scrape tinh duoc; congbothongtin.ssc.gov.vn tra ve 503 (khong truy cap duoc luc
research). Phuong an kha thi nhat da xac nhan: CafeF co san 1 API JSON cong khai
(khong can auth) tong hop dung cong bo thong tin (bao cao tai chinh quy/nam) tu cac
san - goi truc tiep endpoint nay thay vi scrape HTML.

Endpoint: GET https://cafef.vn/du-lieu/ajax/ajaxcongbothongtin.ashx
  ?symbol=&pageindex=1&pagesize=<N>&reporttype=&startdate=&enddate=&center=
Tra ve JSON {"Data": {"BctcList": [...], "Count": <tong so>}, "Success": true}.
Moi item co Symbol, CompanyName, Year, Quarter, ReportType, Content (mo ta ngan,
vd "Bao cao tai chinh hop nhat quy 2 nam 2026"), LinkFile (duong dan PDF, tuong doi),
CreateDate (dang .NET JSON date "/Date(<epoch_ms>)/")."""

import re
from datetime import datetime

import httpx

BASE_URL = "https://cafef.vn"
AJAX_URL = f"{BASE_URL}/du-lieu/ajax/ajaxcongbothongtin.ashx"
SOURCE_NAME = "cafef_disclosure"

_HEADERS = {"User-Agent": "Mozilla/5.0 (compatible; stockdata-research-bot/0.1)"}

_DOTNET_DATE_RE = re.compile(r"/Date\((\d+)\)/")


def _parse_dotnet_date(raw: str | None) -> datetime | None:
    if not raw:
        return None
    m = _DOTNET_DATE_RE.search(raw)
    if m is None:
        return None
    try:
        return datetime.fromtimestamp(int(m.group(1)) / 1000)
    except (ValueError, OSError):
        return None


async def fetch_articles(limit: int = 30) -> list[dict]:
    params = {
        "symbol": "", "pageindex": 1, "pagesize": limit,
        "reporttype": "", "startdate": "", "enddate": "", "center": "",
    }
    async with httpx.AsyncClient(headers=_HEADERS, timeout=15.0) as client:
        resp = await client.get(AJAX_URL, params=params)
        resp.raise_for_status()
        payload = resp.json()

    if not payload.get("Success"):
        return []

    articles: list[dict] = []
    for item in payload.get("Data", {}).get("BctcList", []):
        published_at = _parse_dotnet_date(item.get("CreateDate"))
        if published_at is None:
            continue
        symbol = item.get("Symbol", "")
        content = item.get("Content", "")
        link_file = item.get("LinkFile", "")
        if not symbol or not link_file:
            continue
        url = link_file if link_file.startswith("http") else BASE_URL + link_file

        articles.append(
            {
                "url": url,
                "source": SOURCE_NAME,
                # Ma CP dung dau tieu de de _tag_tickers() (crawler.py) khop \bSYMBOL\b.
                "title": f"{symbol}: {content}",
                "body": item.get("CompanyName", ""),
                "published_at": published_at,
            }
        )
        if len(articles) >= limit:
            break

    return articles

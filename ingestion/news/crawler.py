"""Dieu phoi: goi tung nguon tin (hien tai: cafef, cafef_disclosure, vnexpress), gan tag ma CP theo ca ma
ticker LAN ten cong ty (rut gon tu company_info.organ_name - vd "A Chau" cho
ACB), tinh sentiment tho, publish vao Redis stream news.raw. Chay dinh ky qua
scheduler (xem scheduler/scheduler.py), khong phai 1 stream lien tuc nhu gia."""

import asyncio
import logging
import os
import re

import psycopg
import redis.asyncio as redis

from news import sentiment
from news.sentiment import strip_accents
from news.sources import cafef, disclosure, vnexpress
from streaming.redis_streams import STREAM_NEWS_RAW

log = logging.getLogger(__name__)

# them parser nguon moi (vd vietstock) vao day, cung giao dien fetch_articles(limit) -> list[dict]
SOURCES = [cafef, disclosure, vnexpress]

# Cac tien to phap ly pho bien trong ten day du cua doanh nghiep VN - bo di de
# con lai phan ten rieng biet (vd "Cong ty Co phan Thep Nam Kim" -> "Thep Nam Kim").
_ORGAN_PREFIX_RE = re.compile(
    r"^(ngan hang (thuong mai co phan|tmcp)|tong cong ty( co phan)?|"
    r"cong ty (co phan|tnhh)|tap doan)\s+",
)
_MIN_SHORT_NAME_LEN = 6  # tranh ten rut gon qua ngan/chung chung gay gan tag sai

# Phase G3: nhieu ma duoc goi bang TEN THUONG HIEU khac han ten phap nhan day du - vd
# "The Gioi Di Dong"/"Dien May Xanh"/"Bach Hoa Xanh" cho MWG - _short_company_name()
# chi cat tien to phap ly, khong xu ly duoc truong hop nay. Danh sach nho, chon tay cac
# ma tieu dung/ban le hay duoc goi ten khac mã nhat (da xac nhan qua tim hieu ten
# thuong hieu thuc te tren thi truong VN, khong doan mo).
_BRAND_ALIASES: dict[str, list[str]] = {
    "MWG": ["the gioi di dong", "dien may xanh", "bach hoa xanh"],
    "FRT": ["fpt shop", "fpt retail", "long chau"],
    "DGW": ["digiworld"],
    "VNM": ["vinamilk"],
    "SAB": ["sabeco", "bia sai gon"],
    "MSN": ["masan"],
    "VRE": ["vincom retail"],
    "VHM": ["vinhomes"],
    "VIC": ["vingroup"],
    "PNJ": ["vang bac da quy phu nhuan", "trang suc pnj"],
    "HPG": ["hoa phat"],
    "GAS": ["pv gas"],
    "PLX": ["petrolimex"],
    "CTG": ["vietinbank"],
    "BID": ["bidv"],
    "VCB": ["vietcombank"],
    "TCB": ["techcombank"],
    "ACB": ["a chau"],
}


def _short_company_name(organ_name: str | None) -> str | None:
    if not organ_name:
        return None
    normalized = strip_accents(organ_name)
    stripped = _ORGAN_PREFIX_RE.sub("", normalized, count=1).strip()
    return stripped if len(stripped) >= _MIN_SHORT_NAME_LEN else None


def _load_symbols(dsn: str) -> list[tuple[str, str | None]]:
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(
            """SELECT s.symbol, c.organ_name FROM symbols s
               LEFT JOIN company_info c ON c.symbol = s.symbol"""
        )
        return cur.fetchall()


def _tag_tickers(text: str, symbols: list[tuple[str, str | None]]) -> list[str]:
    normalized = strip_accents(text)
    tagged = []
    for symbol, organ_name in symbols:
        if re.search(rf"\b{re.escape(symbol)}\b", text):
            tagged.append(symbol)
            continue
        short_name = _short_company_name(organ_name)
        if short_name and short_name in normalized:
            tagged.append(symbol)
            continue
        if any(alias in normalized for alias in _BRAND_ALIASES.get(symbol, [])):
            tagged.append(symbol)
    return tagged


async def run_once(redis_url: str, dsn: str) -> int:
    symbols = _load_symbols(dsn)
    r = redis.from_url(redis_url, decode_responses=True)
    published = 0

    for source in SOURCES:
        try:
            articles = await source.fetch_articles()
        except Exception:
            log.exception("crawl that bai cho nguon %s", source.SOURCE_NAME)
            continue

        for article in articles:
            full_text = f"{article['title']} {article['body']}"
            tickers = _tag_tickers(full_text, symbols)
            sentiment_score = sentiment.score(full_text)
            await r.xadd(
                STREAM_NEWS_RAW,
                {
                    "url": article["url"],
                    "source": article["source"],
                    "title": article["title"],
                    "body": article["body"],
                    "published_at": article["published_at"].isoformat(),
                    "tickers": ",".join(tickers),
                    "sentiment_score": sentiment_score,
                },
            )
            published += 1

    return published


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    n = asyncio.run(run_once(os.environ["REDIS_URL"], os.environ["DATABASE_URL"]))
    log.info("da publish %d tin tuc", n)

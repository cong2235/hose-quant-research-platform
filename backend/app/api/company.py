"""Thong tin cong ty (ten, mo ta/lich su, chu tich) cho panel canh chart.
Cache trong Postgres (company_info) vi vnstock Company().overview()/officers()
bi gioi han rate limit - chi fetch that khi chua co du lieu hoac da cu."""

import asyncio
import logging

import pandas as pd
from fastapi import APIRouter, HTTPException, Request

router = APIRouter()
log = logging.getLogger(__name__)

_CACHE_MAX_AGE_DAYS = 30


def _fetch_from_vnstock(symbol: str) -> dict:
    from vnstock import Company

    company = Company(symbol=symbol, source="VCI")
    overview = company.overview()
    if overview.empty:
        return {}

    row = overview.iloc[0]
    chairman = None
    try:
        officers = company.officers()
        chairman_rows = officers[officers["officer_position"].str.contains("Chủ tịch", na=False)]
        if not chairman_rows.empty:
            chairman = chairman_rows.iloc[0]["officer_name"]
    except Exception:
        log.exception("khong lay duoc officers cho %s", symbol)

    listing_date = pd.to_datetime(row.get("listing_date"), errors="coerce")
    return {
        "organ_name": row.get("organ_name"),
        "profile": row.get("company_profile"),
        "listing_date": listing_date.date() if pd.notna(listing_date) else None,
        "chairman": chairman,
    }


@router.get("/company/{symbol}")
async def get_company_info(symbol: str, request: Request):
    symbol = symbol.upper()
    pool = request.app.state.db_pool.pool

    async with pool.connection() as conn, conn.cursor() as cur:
        await cur.execute(
            """SELECT organ_name, profile, listing_date, chairman, fetched_at
               FROM company_info WHERE symbol = %s
               AND fetched_at > now() - make_interval(days => %s)""",
            (symbol, _CACHE_MAX_AGE_DAYS),
        )
        row = await cur.fetchone()

    if row is not None:
        return {
            "symbol": symbol,
            "organ_name": row[0],
            "profile": row[1],
            "listing_date": row[2].isoformat() if row[2] else None,
            "chairman": row[3],
        }

    try:
        data = await asyncio.to_thread(_fetch_from_vnstock, symbol)
    except Exception:
        log.exception("khong fetch duoc company info cho %s", symbol)
        raise HTTPException(status_code=502, detail="khong lay duoc thong tin cong ty")

    if not data:
        raise HTTPException(status_code=404, detail="khong tim thay thong tin cong ty")

    async with pool.connection() as conn, conn.cursor() as cur:
        await cur.execute(
            """INSERT INTO company_info (symbol, organ_name, profile, listing_date, chairman, fetched_at)
               VALUES (%s, %s, %s, %s, %s, now())
               ON CONFLICT (symbol) DO UPDATE SET
                   organ_name = EXCLUDED.organ_name, profile = EXCLUDED.profile,
                   listing_date = EXCLUDED.listing_date, chairman = EXCLUDED.chairman,
                   fetched_at = now()""",
            (symbol, data.get("organ_name"), data.get("profile"), data.get("listing_date"), data.get("chairman")),
        )
        await conn.commit()

    return {
        "symbol": symbol,
        "organ_name": data.get("organ_name"),
        "profile": data.get("profile"),
        "listing_date": data.get("listing_date").isoformat() if data.get("listing_date") else None,
        "chairman": data.get("chairman"),
    }

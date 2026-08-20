from fastapi import APIRouter, Query, Request

router = APIRouter()


@router.get("/news")
async def get_news(request: Request, symbol: str | None = None, limit: int = Query(30, le=200)):
    pool = request.app.state.db_pool.pool
    async with pool.connection() as conn, conn.cursor() as cur:
        if symbol:
            await cur.execute(
                """SELECT n.id, n.title, n.url, n.source, n.published_at, n.sentiment_score
                   FROM news n JOIN news_tickers nt ON nt.news_id = n.id
                   WHERE nt.symbol = %s ORDER BY n.published_at DESC LIMIT %s""",
                (symbol.upper(), limit),
            )
        else:
            await cur.execute(
                """SELECT id, title, url, source, published_at, sentiment_score
                   FROM news ORDER BY published_at DESC LIMIT %s""",
                (limit,),
            )
        rows = await cur.fetchall()

    return [
        {
            "id": r[0],
            "title": r[1],
            "url": r[2],
            "source": r[3],
            "published_at": r[4].isoformat() if r[4] else None,
            "sentiment_score": r[5],
        }
        for r in rows
    ]

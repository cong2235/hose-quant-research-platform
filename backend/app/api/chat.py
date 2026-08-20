"""Chat 'chuyen gia tai chinh' - 2 mode:
- "general" (mac dinh, hanh vi cu): dung Claude Opus 4.8 qua Tool Runner, cac tool
  chi doc du lieu noi bo (predictions_log/bars/company_info/news) qua cung 1 pool
  DB voi cac route khac, KHONG goi web search song - tranh AI bia so lieu.
  TAM THOI goi thang Anthropic API (ANTHROPIC_API_KEY) thay vi AWS Bedrock -
  tai khoan AWS chua duoc cap entitlement Bedrock cho model Claude (loi 403
  "not available for this account"). Da mo case AWS Support, se doi lai Bedrock
  (AsyncAnthropicBedrockMantle + model id "anthropic.claude-opus-4-8") sau.
- "trading" (moi): persona "chuyen gia trading ngan han", tu van thoi diem
  mua/ban. Anthropic API/Bedrock o tren deu CHUA dung duoc luc viet - dung tam
  router API tuong thich OpenAI (LLM_ROUTER_*, cung nguon da dung on dinh cho
  model/training/sentiment_labeling.py). Model mien phi qua router KHONG dam bao
  ho tro function-calling dang tin cay, nen mode nay KHONG dung tool-calling tu
  dong nhu tool_runner - server tu truy van DB lay du lieu can thiet TRUOC, nhoi
  vao prompt, roi goi router 1 lan duy nhat (xem _build_trading_context/_call_trading_llm)."""

import json
import logging
import os
from typing import Literal

import httpx
from anthropic import AsyncAnthropic, beta_async_tool
from fastapi import APIRouter, Request
from pydantic import BaseModel

router = APIRouter()
log = logging.getLogger(__name__)

_MODEL = "claude-opus-4-8"
_MAX_TOKENS = 4096

_HORIZON_INTERVAL = {"3d": "1d", "15m": "1m"}

_SYSTEM_PROMPT = """\
Ban la mot chuyen gia tai chinh ho tro nguoi dung Viet Nam theo doi va ra quyet dinh \
dau tu co phieu tren san HOSE. Vai tro cua ban la HO TRO QUYET DINH, khong phai ra lenh:
- Trinh bay du lieu, xac suat, muc do rui ro de nguoi dung tu can nhac - KHONG bao \
gio noi thang "mua ngay"/"ban ngay" nhu mot menh lenh chac chan.
- LUON dung tool duoc cung cap de lay so lieu that truoc khi tra loi ve gia, du \
doan, tin tuc hay thong tin cong ty - KHONG duoc tu bia so.
- Neu tool khong co du lieu (vd ma khong ton tai, chua co du doan), noi ro la \
khong co du lieu, khong doan mo.

Gioi han he thong PHAI cong khai khi lien quan:
- He thong hien chi co 2 khung du doan that: "15m" (~15 phut toi, dua tren nen \
phut) va "3d" (~3 ngay giao dich toi, dua tren nen ngay). KHONG co model du doan \
dai han (tuan/thang/nam) - neu nguoi dung hoi du doan dai han, noi ro gioi han nay \
thay vi tu suy dien mot du doan dai han khong co model dung dan.
- Do chinh xac du doan huong (dung/sai) do luong thuc te hien vao khoang 37-48% \
tuy khung thoi gian va co lech lop (khong deu giua up/down/flat) - PHAI chu dong \
nhac lai con so nay (dung tool get_prediction_accuracy de lay so that theo tung \
ma) khi dua ra tu van, khong duoc giau de nguoi dung hieu lam la du doan dang tin cay cao.
- Du lieu gia hien tai chay tren ha tang replay/backtest noi bo, khong phai feed \
gia realtime tu san giao dich that.

Tra loi ngan gon, ro rang, bang tieng Viet, dua tren so lieu that lay tu tool.\
"""


def _serialize(value):
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return value


def _make_tools(pool):
    @beta_async_tool
    async def get_prediction(symbol: str, horizon: str = "3d") -> dict:
        """Lay du doan AI gan nhat cho 1 ma co phieu, kem giai thich.

        Args:
            symbol: Ma co phieu, vd MWG, VCB.
            horizon: Khung du doan - "3d" (3 ngay toi) hoac "15m" (15 phut toi).
        """
        async with pool.connection() as conn, conn.cursor() as cur:
            await cur.execute(
                """SELECT as_of_ts, target_ts, predicted_class, class_probs,
                          predicted_return_p50, predicted_price_p10,
                          predicted_price_p50, predicted_price_p90, explanation
                   FROM predictions_log
                   WHERE symbol = %s AND horizon = %s
                   ORDER BY as_of_ts DESC LIMIT 1""",
                (symbol.upper(), horizon),
            )
            row = await cur.fetchone()
        if row is None:
            return {"error": f"chua co du doan nao cho {symbol.upper()} o khung {horizon}"}
        return {
            "symbol": symbol.upper(),
            "horizon": horizon,
            "as_of_ts": _serialize(row[0]),
            "target_ts": _serialize(row[1]),
            "predicted_class": row[2],
            "class_probs": row[3],
            "predicted_return_p50": row[4],
            "predicted_price_p10": row[5],
            "predicted_price_p50": row[6],
            "predicted_price_p90": row[7],
            "explanation": row[8],
        }

    @beta_async_tool
    async def get_prediction_accuracy(symbol: str, horizon: str = "3d", limit: int = 50) -> dict:
        """Ty le du doan dung huong thuc te (so du doan da co ket qua that) cho 1 ma.

        Args:
            symbol: Ma co phieu.
            horizon: "3d" hoac "15m".
            limit: So lan du doan gan nhat da co ket qua de tinh ty le (mac dinh 50).
        """
        async with pool.connection() as conn, conn.cursor() as cur:
            await cur.execute(
                """SELECT p.predicted_class, a.actual_class
                   FROM predictions_log p
                   JOIN label_actuals a
                       ON a.symbol = p.symbol AND a.horizon = p.horizon AND a.as_of_ts = p.as_of_ts
                   WHERE p.symbol = %s AND p.horizon = %s
                   ORDER BY p.as_of_ts DESC LIMIT %s""",
                (symbol.upper(), horizon, limit),
            )
            rows = await cur.fetchall()
        total = len(rows)
        correct = sum(1 for predicted, actual in rows if predicted == actual)
        return {
            "symbol": symbol.upper(),
            "horizon": horizon,
            "total_du_doan_da_co_ket_qua": total,
            "so_lan_dung_huong": correct,
            "ty_le_dung": (correct / total) if total > 0 else None,
        }

    @beta_async_tool
    async def get_price_history(symbol: str, interval: str = "1d", limit: int = 30) -> list:
        """Lay lich su gia gan day cua 1 ma (nen ngay hoac nen phut).

        Args:
            symbol: Ma co phieu.
            interval: "1d" (nen ngay) hoac "1m" (nen phut).
            limit: So nen gan nhat can lay (mac dinh 30, toi da 200).
        """
        limit = min(limit, 200)
        async with pool.connection() as conn, conn.cursor() as cur:
            await cur.execute(
                """SELECT ts, open, high, low, close, volume FROM bars
                   WHERE symbol = %s AND interval = %s
                   ORDER BY ts DESC LIMIT %s""",
                (symbol.upper(), interval, limit),
            )
            rows = await cur.fetchall()
        rows.reverse()
        return [
            {"time": _serialize(r[0]), "open": r[1], "high": r[2], "low": r[3], "close": r[4], "volume": r[5]}
            for r in rows
        ]

    @beta_async_tool
    async def get_company_info(symbol: str) -> dict:
        """Lay thong tin cong ty da cache (ten, mo ta, chu tich, ngay niem yet).

        Args:
            symbol: Ma co phieu.
        """
        async with pool.connection() as conn, conn.cursor() as cur:
            await cur.execute(
                """SELECT organ_name, profile, listing_date, chairman
                   FROM company_info WHERE symbol = %s""",
                (symbol.upper(),),
            )
            row = await cur.fetchone()
        if row is None:
            return {"error": f"chua co thong tin cong ty duoc cache cho {symbol.upper()}"}
        return {
            "symbol": symbol.upper(),
            "organ_name": row[0],
            "profile": row[1],
            "listing_date": _serialize(row[2]),
            "chairman": row[3],
        }

    @beta_async_tool
    async def get_recent_news(symbol: str | None = None, limit: int = 10) -> list:
        """Lay tin tuc gan day, co the loc theo 1 ma co phieu.

        Args:
            symbol: Ma co phieu de loc tin lien quan, de trong de lay tin thi truong chung.
            limit: So tin gan nhat can lay (mac dinh 10, toi da 50).
        """
        limit = min(limit, 50)
        async with pool.connection() as conn, conn.cursor() as cur:
            if symbol:
                await cur.execute(
                    """SELECT n.title, n.url, n.source, n.published_at, n.sentiment_score
                       FROM news n JOIN news_tickers nt ON nt.news_id = n.id
                       WHERE nt.symbol = %s ORDER BY n.published_at DESC LIMIT %s""",
                    (symbol.upper(), limit),
                )
            else:
                await cur.execute(
                    """SELECT title, url, source, published_at, sentiment_score
                       FROM news ORDER BY published_at DESC LIMIT %s""",
                    (limit,),
                )
            rows = await cur.fetchall()
        return [
            {
                "title": r[0],
                "url": r[1],
                "source": r[2],
                "published_at": _serialize(r[3]),
                "sentiment_score": r[4],
            }
            for r in rows
        ]

    @beta_async_tool
    async def list_sectors() -> list:
        """Lay danh sach cac nhom nganh va ma co phieu trong tung nganh dang duoc theo doi."""
        async with pool.connection() as conn, conn.cursor() as cur:
            await cur.execute(
                """SELECT sector, array_agg(symbol ORDER BY symbol) AS symbols
                   FROM symbols WHERE sector NOT IN ('index', 'macro') GROUP BY sector ORDER BY sector"""
            )
            rows = await cur.fetchall()
        return [{"sector": r[0], "symbols": r[1]} for r in rows]

    @beta_async_tool
    async def get_watchlist_predictions(symbols: list[str], horizon: str = "3d") -> list:
        """So sanh du doan moi nhat + gia dong cua gan nhat cho nhieu ma cung luc \
- dung khi nguoi dung hoi 'nen mua ma nao trong nhom X'.

        Args:
            symbols: Danh sach ma co phieu can so sanh, vd ["MWG", "VCB", "ACB"].
            horizon: "3d" hoac "15m".
        """
        symbol_list = [s.strip().upper() for s in symbols if s.strip()]
        if not symbol_list:
            return []
        async with pool.connection() as conn, conn.cursor() as cur:
            await cur.execute(
                """SELECT DISTINCT ON (p.symbol)
                          p.symbol, p.as_of_ts, p.predicted_class, p.predicted_return_p50,
                          (SELECT b.close FROM bars b
                           WHERE b.symbol = p.symbol AND b.interval = %s
                           ORDER BY b.ts DESC LIMIT 1) AS last_close
                   FROM predictions_log p
                   WHERE p.symbol = ANY(%s) AND p.horizon = %s
                   ORDER BY p.symbol, p.as_of_ts DESC""",
                (_HORIZON_INTERVAL.get(horizon, "1d"), symbol_list, horizon),
            )
            rows = await cur.fetchall()
        return [
            {
                "symbol": r[0],
                "as_of_ts": _serialize(r[1]),
                "predicted_class": r[2],
                "predicted_return_p50": r[3],
                "last_close": r[4],
            }
            for r in rows
        ]

    return [
        get_prediction,
        get_prediction_accuracy,
        get_price_history,
        get_company_info,
        get_recent_news,
        list_sectors,
        get_watchlist_predictions,
    ]


_TRADING_SYSTEM_PROMPT = """\
Ban la mot chuyen gia trading ngan han, ho tro nguoi dung Viet Nam canh thoi \
diem mua/ban co phieu tren san HOSE de kiem loi. Vai tro cua ban la HO TRO \
QUYET DINH, khong phai ra lenh:
- Chi duoc dua ra nhan dinh dua tren du lieu trong muc "DU LIEU THAT" duoc cung \
cap duoi day - KHONG duoc tu bia so lieu. Neu du lieu can thiet khong co trong \
do (vd hoi ma khong co trong danh sach theo doi), noi ro la khong co du lieu.
- KHONG bao gio noi thang "mua ngay"/"ban ngay" nhu 1 menh lenh chac chan - \
trinh bay xac suat, muc do rui ro de nguoi dung tu can nhac.

Gioi han he thong PHAI cong khai khi lien quan:
- He thong hien chi co 2 khung du doan that: "15m" (~15 phut toi, dua tren nen \
phut) va "3d" (~3 ngay giao dich toi, dua tren nen ngay). KHONG co model du doan \
dai han (tuan/thang/nam).
- Do chinh xac du doan huong do luong thuc te theo tung nguong tin cay (confidence) \
cua chinh model: duoi 60% tin cay ~48% dung huong, 60-80% tin cay ~70% dung huong, \
tren 80% tin cay ~89% dung huong - PHAI neu ro nguong tin cay cua tin hieu dang \
noi toi, khong duoc de nguoi dung hieu nham moi du doan deu dang tin nhu nhau.
- Neu du lieu the hien tin hieu o horizon 15m: PHAI canh bao ro rang day la mo \
phong ly thuyet - mua roi ban lai trong vai chuc phut/vai gio KHONG thuc thi \
duoc that trong tai khoan chung khoan co so thong thuong o Viet Nam (co phieu \
chi ve tai khoan sau T+2, khong co T+0), tru khi dung margin/phai sinh (hop dong \
tuong lai VN30). Horizon 3d thuc thi duoc that vi khop voi chu ky thanh toan.
- He thong tu van dua tren cac nguong: vao lenh khi tin cay >=60%, chi vao them \
(nhoi lenh) khi tin cay >=80%, cat lo neu gia di ra ngoai dai du doan p10/p90 luc \
vao lenh, sau khi lai vuot 0.3% thi chi cat khi lai lui qua 0.15% tu dinh (trailing \
stop) thay vi thoat ngay khi model dao dong nho - co the nhac lai cac nguong nay \
khi giai thich ly do tu van vao/ra lenh de nhat quan voi chinh he thong.
- Du lieu gia hien tai chay tren ha tang replay/backtest noi bo, khong phai feed \
gia realtime tu san giao dich that.

Tra loi ngan gon, ro rang, bang tieng Viet, CHI dua tren du lieu trong "DU LIEU THAT" duoi day.\
"""


async def _build_trading_context(pool, symbol: str | None) -> dict:
    """Truy van san du lieu can cho tu van trading - khong dung tool-calling (xem
    docstring dau file). Neu co symbol: du doan moi nhat ca 2 horizon + accuracy.
    Neu khong: top co hoi (opportunities) 2 chieu, tai dung dung SQL cua
    predictions.py::get_opportunities."""
    if symbol:
        symbol = symbol.upper()
        result: dict = {"symbol": symbol, "predictions": {}}
        async with pool.connection() as conn, conn.cursor() as cur:
            for horizon in ("15m", "3d"):
                await cur.execute(
                    """SELECT as_of_ts, target_ts, predicted_class, class_probs,
                              predicted_return_p10, predicted_return_p50, predicted_return_p90
                       FROM predictions_log
                       WHERE symbol = %s AND horizon = %s
                       ORDER BY as_of_ts DESC LIMIT 1""",
                    (symbol, horizon),
                )
                row = await cur.fetchone()
                pred = None
                if row is not None:
                    pred = {
                        "as_of_ts": _serialize(row[0]),
                        "target_ts": _serialize(row[1]),
                        "predicted_class": row[2],
                        "confidence": (row[3] or {}).get(row[2]),
                        "predicted_return_p10": row[4],
                        "predicted_return_p50": row[5],
                        "predicted_return_p90": row[6],
                    }
                result["predictions"][horizon] = pred

                await cur.execute(
                    """SELECT p.predicted_class, a.actual_class
                       FROM predictions_log p
                       JOIN label_actuals a
                           ON a.symbol = p.symbol AND a.horizon = p.horizon AND a.as_of_ts = p.as_of_ts
                       WHERE p.symbol = %s AND p.horizon = %s
                       ORDER BY p.as_of_ts DESC LIMIT 50""",
                    (symbol, horizon),
                )
                acc_rows = await cur.fetchall()
                total = len(acc_rows)
                correct = sum(1 for predicted, actual in acc_rows if predicted == actual)
                result[f"accuracy_{horizon}"] = {
                    "total_du_doan_da_co_ket_qua": total,
                    "ty_le_dung": (correct / total) if total > 0 else None,
                }
        return result

    context: dict = {"opportunities": {}}
    async with pool.connection() as conn, conn.cursor() as cur:
        for direction in ("up", "down"):
            await cur.execute(
                """SELECT symbol, as_of_ts, predicted_class, confidence,
                          predicted_return_p10, predicted_return_p50, predicted_return_p90
                   FROM (
                       SELECT DISTINCT ON (p.symbol)
                              p.symbol, p.as_of_ts, p.predicted_class,
                              (p.class_probs ->> p.predicted_class)::float AS confidence,
                              p.predicted_return_p10, p.predicted_return_p50, p.predicted_return_p90
                       FROM predictions_log p
                       WHERE p.horizon = '15m'
                       ORDER BY p.symbol, p.as_of_ts DESC
                   ) latest
                   WHERE predicted_class = %s AND confidence >= 0.6
                   ORDER BY confidence DESC
                   LIMIT 10""",
                (direction,),
            )
            rows = await cur.fetchall()
            context["opportunities"][direction] = [
                {
                    "symbol": r[0],
                    "as_of_ts": _serialize(r[1]),
                    "predicted_class": r[2],
                    "confidence": r[3],
                    "predicted_return_p10": r[4],
                    "predicted_return_p50": r[5],
                    "predicted_return_p90": r[6],
                }
                for r in rows
            ]
    return context


async def _call_trading_llm(client: httpx.AsyncClient, system: str, messages: list[dict]) -> str:
    """OpenAI-compatible /chat/completions qua router - cung pattern voi
    model/training/sentiment_labeling.py::_call_llm (bao gom cach parse boi router
    co the tra JSON kem rac phia sau, can raw_decode() thay vi resp.json())."""
    resp = await client.post(
        "/chat/completions",
        json={
            "model": os.environ["LLM_ROUTER_MODEL"],
            "max_tokens": _MAX_TOKENS,
            "messages": [{"role": "system", "content": system}, *messages],
        },
    )
    resp.raise_for_status()
    payload, _ = json.JSONDecoder().raw_decode(resp.text)
    return payload["choices"][0]["message"]["content"]


class ChatMessageIn(BaseModel):
    role: str
    content: str


class ChatRequest(BaseModel):
    messages: list[ChatMessageIn]
    symbol: str | None = None
    mode: Literal["general", "trading"] = "general"


@router.post("/chat")
async def chat(body: ChatRequest, request: Request):
    pool = request.app.state.db_pool.pool
    messages = [{"role": m.role, "content": m.content} for m in body.messages]

    if body.mode == "trading":
        router_client: httpx.AsyncClient = request.app.state.llm_router_client
        context = await _build_trading_context(pool, body.symbol)
        system = _TRADING_SYSTEM_PROMPT + f"\n\nDU LIEU THAT:\n{json.dumps(context, ensure_ascii=False)}"
        try:
            reply = await _call_trading_llm(router_client, system, messages)
        except Exception:
            log.exception("loi goi LLM router cho mode trading")
            return {"reply": "Xin loi, hien khong the tra loi. Vui long thu lai."}
        return {"reply": reply or "Xin loi, hien khong the tra loi. Vui long thu lai."}

    client: AsyncAnthropic = request.app.state.anthropic_client

    system = _SYSTEM_PROMPT
    if body.symbol:
        system += f"\n\nMa co phieu nguoi dung dang xem tren man hinh: {body.symbol.upper()}."

    runner = client.beta.messages.tool_runner(
        model=_MODEL,
        max_tokens=_MAX_TOKENS,
        system=system,
        thinking={"type": "adaptive"},
        tools=_make_tools(pool),
        messages=messages,
    )

    last = None
    async for message in runner:
        last = message

    if last is None:
        return {"reply": "Xin loi, hien khong the tra loi. Vui long thu lai."}

    reply = "".join(b.text for b in last.content if b.type == "text")
    return {"reply": reply or "Xin loi, hien khong the tra loi. Vui long thu lai."}

"""Paper trading engine: mo phong giao dich tren tin hieu du doan THAT (KHONG dat
lenh that) - doc lien tuc tu stream `predictions`, tu quan ly vi the (mo/giu/thoat)
theo quy tac da thong nhat (xem plan Phase 9):
- Vao lenh moi khi tin cay >= ENTRY_CONFIDENCE (mac dinh 0.6).
- Da co vi the tren cung ma -> CHI chong lenh them khi tin cay MOI >= STACK_CONFIDENCE
  (mac dinh 0.8, cao hon han nguong vao lenh thuong).
- Thoat lenh khi 1 trong cac dieu xay ra: (a) model doi chieu quan diem cho DUNG ma
  do (predicted_class khac huong dang giu, hoac tin cay tut duoi HOLD_MIN_CONFIDENCE) -
  CHI ap dung khi lenh CHUA lai vuot nguong kich hoat trailing (xem duoi), (b) cat lo
  an toan - gia thuc te di NGOAI bang du doan (p10/p90) tai thoi diem vao lenh, (c) qua
  han giu toi da (MAX_HOLD_MULTIPLIER x do dai horizon), (d) trailing-stop - sau khi
  lenh DA lai vuot TRAILING_ACTIVATION_RETURN, thoat theo do lui tu dinh lai chua chot
  (TRAILING_GIVEBACK_RETURN) hoac khi model dao chieu voi do tin cay CAO
  (EXIT_STRONG_REVERSAL_CONFIDENCE), thay vi thoat theo bat ky dao dong nho nao cua
  model - muc tieu la "giu lenh tim dinh tot hon" thay vi chot ngay khi vua co lai nho.

Gia "hien tai" duoc suy nguoc tu chinh message du doan (predicted_price_p50 va
predicted_return_p50 da co san), khong can truy van rieng bang bars - vi
predicted_price_p50 = last_close * (1 + p50) da duoc inference-service tinh san.

PnL da tru phi mua/ban + thue ban (config.BUY_FEE_PCT/SELL_FEE_PCT/SELL_TAX_PCT) - xem
cot `fee_amount` de tach rieng lai gop vs phi. Co circuit breaker mem: ngung mo lenh
MOI (khong anh huong lenh dang mo) neu tong pnl trong ngay <= -MAX_DAILY_LOSS_VND.

Phase D: sizing fixed-fractional theo % von KHA DUNG (_get_available_cash(), khong con
BET_AMOUNT co dinh) + mo phong thanh toan T+2.5 (cot `settlement_ts` - von goc cua 1
lenh ban chi "ve vi" sau 2 phien giao dich, lam von kha dung giam tam thoi sau khi dong
lenh cho toi luc do)."""

import asyncio
import logging
import os
from datetime import datetime, timedelta

from psycopg_pool import ConnectionPool

from features.horizons import HORIZONS
from paper_trading import config
from streaming.redis_streams import CG_PAPER_TRADING, STREAM_PREDICTIONS, consume_group, make_redis_client

log = logging.getLogger(__name__)

# F2: circuit breaker duoc kiem tra lai o MOI message trong khi dang trip (co the hang
# chuc/tram lan/ngay) - chi gui canh bao Telegram 1 LAN/ngay luc MOI trip (khong phai
# moi lan bi chan), tranh spam. Reset tu nhien khi sang ngay giao dich moi (cung logic
# voi _get_today_realized_pnl: moc so sanh luon la "hom nay").
_circuit_breaker_alerted_date = None


def _get_open_positions(pool: ConnectionPool, symbol: str) -> list[tuple]:
    # Loc them theo config.HORIZON (29/07): can thiet tu khi chay nhieu engine song song
    # (vd 15m + 3d) - neu khong loc, 2 engine cung quan tam 1 ma se thay nham vi the cua
    # nhau, pha vo logic nhoi lenh/dong lenh.
    with pool.connection() as conn, conn.cursor() as cur:
        cur.execute(
            """SELECT id, direction, entry_ts, entry_price, entry_confidence,
                      entry_return_p10, entry_return_p90, bet_amount, peak_return
               FROM paper_trades WHERE symbol = %s AND horizon = %s AND status = 'open'
               ORDER BY entry_ts DESC""",
            (symbol, config.HORIZON),
        )
        return cur.fetchall()


def _get_total_open_positions(pool: ConnectionPool) -> int:
    """Tong so vi the dang mo cua horizon nay (cong tat ca ma) - dung cho gate
    MAX_CONCURRENT_POSITIONS (mo phong von nho, xem config.py)."""
    with pool.connection() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT count(*) FROM paper_trades WHERE horizon = %s AND status = 'open'",
            (config.HORIZON,),
        )
        return int(cur.fetchone()[0])


def _update_peak(pool: ConnectionPool, trade_id: int, peak_return: float) -> None:
    with pool.connection() as conn:
        conn.execute("UPDATE paper_trades SET peak_return = %s WHERE id = %s", (peak_return, trade_id))


def _close_position(
    pool: ConnectionPool, trade_id: int, exit_ts: datetime, exit_price: float,
    entry_price: float, direction: str, bet_amount: float, exit_reason: str,
) -> None:
    realized_return = exit_price / entry_price - 1
    gross_pnl = bet_amount * realized_return * (1 if direction == "up" else -1)
    # Phi mua + ban + thue ban tinh tren bet_amount (uoc tinh gan dung vi bien dong gia
    # % trong 1 lenh nho, khong anh huong dang ke gia tri danh nghia) - THIEU truoc day,
    # khien PnL hien thi "co lai" ao (xem ghi chu config.py).
    fee_amount = bet_amount * (config.BUY_FEE_PCT + config.SELL_FEE_PCT + config.SELL_TAX_PCT)
    pnl = gross_pnl - fee_amount
    # SETTLEMENT_ENABLED=false (vd horizon 15m) -> settle NGAY, khong khoa von 2.5 ngay -
    # T+2.5 chi hop ly voi horizon co tan suat giao dich ~khop chu ky thanh toan (xem
    # config.py). settle that (_settlement_ts) chi ap dung khi enabled.
    settlement_ts = _settlement_ts(exit_ts) if config.SETTLEMENT_ENABLED else exit_ts
    with pool.connection() as conn:
        conn.execute(
            """UPDATE paper_trades SET status = 'closed', exit_ts = %s, exit_price = %s,
                                        exit_reason = %s, pnl = %s, fee_amount = %s,
                                        settlement_ts = %s WHERE id = %s""",
            (exit_ts, exit_price, exit_reason, pnl, fee_amount, settlement_ts, trade_id),
        )
    log.info(
        "dong lenh #%s (%s) huong %s: pnl=%.0f (gross=%.0f, phi=%.0f, ve vi luc %s)",
        trade_id, exit_reason, direction, pnl, gross_pnl, fee_amount, settlement_ts,
    )


def _get_avg_turnover_20d(pool: ConnectionPool, symbol: str) -> float:
    with pool.connection() as conn, conn.cursor() as cur:
        cur.execute(
            """SELECT avg(close * volume) * 1000 FROM (
                   SELECT close, volume FROM bars WHERE symbol = %s AND interval = '1d'
                   ORDER BY ts DESC LIMIT 20
               ) recent""",
            (symbol,),
        )
        row = cur.fetchone()
        # close luu don vi "nghin dong" (quy uoc vnstock/VN) - nhan them 1000 de ra VND
        # thuc te (da xac nhan thuc te: HPG ~370-1100 ty/ngay, dung voi 1 co phieu rat
        # thanh khoan, neu khong nhan 1000 se ra sai lech ~1000 lan).
        return float(row[0]) if row and row[0] is not None else 0.0


def _get_today_realized_pnl(pool: ConnectionPool) -> float:
    # Loc theo horizon (29/07) - cung ly do voi _get_open_positions, tranh circuit breaker
    # cua 1 chien luoc bi anh huong boi PnL cua chien luoc khac chay song song.
    with pool.connection() as conn, conn.cursor() as cur:
        cur.execute(
            """SELECT COALESCE(sum(pnl), 0) FROM paper_trades
               WHERE horizon = %s AND status = 'closed' AND exit_ts >= date_trunc('day', now())""",
            (config.HORIZON,),
        )
        return float(cur.fetchone()[0])


def _settlement_ts(exit_ts: datetime) -> datetime:
    """T+2.5: von goc + lai/lo cua 1 lenh ban chi ve lai vi sau 2 phien giao dich (bo
    qua Thu 7/CN, KHONG tinh lich nghi le VN - don gian hoa chap nhan duoc o muc do mo
    phong hien tai) roi cong them 12h (mo phong "ve vao chieu T+2").

    LUU Y ve du lieu lich su: cac lenh da dong TRUOC khi Phase D deploy (2026-07-29)
    duoc "grandfathered" - settlement_ts = exit_ts (coi nhu da settle ngay luc dong),
    KHONG ap dung T+2.5 hoi to. Ly do: du lieu do sinh ra trong luc engine CHUA co gioi
    han von, ap T+2.5 hoi to se khoa mot phan lon von "ao" (~1.7 ty dong, ~845 lenh) chi
    vi backfill, gay available_cash am sau va treo viec mo lenh moi khong can thiet - da
    xac nhan bang tay luc verify deploy. T+2.5 chi ap dung THAT cho lenh dong TU DAY tro di."""
    d = exit_ts
    days_added = 0
    while days_added < 2:
        d += timedelta(days=1)
        if d.weekday() < 5:
            days_added += 1
    return d + timedelta(hours=12)


def _get_available_cash(pool: ConnectionPool) -> float:
    """Von kha dung thuc te = von ban dau - von dang "ket" trong lenh dang mo - von goc
    dang "ket" trong lenh da dong nhung CHUA toi settlement_ts (T+2.5) + PNL (khong phai
    bet_amount+pnl!) cua lenh da dong VA da qua settlement_ts. Day la cong thuc snapshot
    (khong phai so du luy ke) nen von goc cua lenh DA settle KHONG duoc cong lai rieng -
    no da duoc tinh san trong hang so STARTING_CAPITAL, chi con PNL la thay doi rong so
    voi luc dau; cong ca bet_amount se bi trung lap von goc (da xac nhan bang vi du tay
    khi verify - cong thuc dau tien co bug nay, da sua). Dung chung cho ca fixed-fractional
    sizing (D1) va gate het von (D2) - xem plan Phase D. Loc theo horizon (29/07) - moi
    horizon co quy von STARTING_CAPITAL rieng, khong duoc cong chung neu chay nhieu
    engine song song (vd 15m + 3d)."""
    with pool.connection() as conn, conn.cursor() as cur:
        cur.execute(
            """SELECT %s
               - COALESCE(sum(CASE WHEN status = 'open' THEN bet_amount ELSE 0 END), 0)
               - COALESCE(sum(CASE WHEN status = 'closed' AND COALESCE(settlement_ts, exit_ts) > now()
                               THEN bet_amount ELSE 0 END), 0)
               + COALESCE(sum(CASE WHEN status = 'closed' AND COALESCE(settlement_ts, exit_ts) <= now()
                               THEN pnl ELSE 0 END), 0)
               FROM paper_trades WHERE horizon = %s""",
            (config.STARTING_CAPITAL, config.HORIZON),
        )
        return float(cur.fetchone()[0])


def _open_position(
    pool: ConnectionPool, symbol: str, horizon: str, direction: str, entry_ts: datetime,
    entry_price: float, confidence: float, p10: float, p90: float, bet_amount: float,
) -> None:
    with pool.connection() as conn:
        conn.execute(
            """INSERT INTO paper_trades (symbol, horizon, direction, entry_ts, entry_price,
                                          entry_confidence, entry_return_p10, entry_return_p90, bet_amount)
               VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)""",
            (symbol, horizon, direction, entry_ts, entry_price, confidence, p10, p90, bet_amount),
        )
    log.info(
        "mo lenh moi %s %s @ %.2f (tin cay %.0f%%, bet=%.0f)", symbol, direction, entry_price, confidence * 100, bet_amount
    )


async def _process_message(pool: ConnectionPool, fields: dict) -> None:
    if fields.get("horizon") != config.HORIZON:
        return

    symbol = fields["symbol"]
    predicted_class = fields["predicted_class"]
    as_of_ts = datetime.fromisoformat(fields["as_of_ts"])
    p10 = float(fields["predicted_return_p10"])
    p50 = float(fields["predicted_return_p50"])
    p90 = float(fields["predicted_return_p90"])
    price_p50 = float(fields["predicted_price_p50"])
    current_price = price_p50 / (1 + p50) if (1 + p50) != 0 else price_p50
    confidence = float(fields.get(f"prob_{predicted_class}", 0.0))

    horizon_bars = HORIZONS[config.HORIZON].bars  # so phut (horizon '1m')
    max_hold = timedelta(minutes=horizon_bars * config.MAX_HOLD_MULTIPLIER)

    open_positions = await asyncio.to_thread(_get_open_positions, pool, symbol)

    for trade_id, direction, entry_ts, entry_price, _entry_confidence, entry_p10, entry_p90, bet_amount, prev_peak in open_positions:
        unrealized_return = current_price / entry_price - 1
        # loi nhuan huong-dieu-chinh: duong bat ke long/short, de so sanh truc tiep
        # voi peak (khop cong thuc pnl trong _close_position).
        profit_return = unrealized_return if direction == "up" else -unrealized_return
        peak_return = max(prev_peak, profit_return)
        armed = peak_return >= config.TRAILING_ACTIVATION_RETURN
        is_reversed = predicted_class != direction

        reason = None
        if direction == "up" and unrealized_return < entry_p10:
            reason = "stop_loss"
        elif direction == "down" and unrealized_return > entry_p90:
            reason = "stop_loss"
        elif armed:
            # Da lai vuot nguong kich hoat - bam theo dinh thay vi thoat theo bat ky
            # dao dong nho nao cua model (xem ghi chu config.py: lenh thang thuc te
            # dang thoat trung binh sau 4.4 phut, chi an ~53% kich ban lac quan p90).
            if profit_return <= peak_return - config.TRAILING_GIVEBACK_RETURN:
                reason = "trailing_stop"
            elif is_reversed and confidence >= config.EXIT_STRONG_REVERSAL_CONFIDENCE:
                reason = "model_reversed"
            elif as_of_ts - entry_ts > max_hold:
                reason = "max_hold_timeout"
        else:
            if is_reversed or confidence < config.HOLD_MIN_CONFIDENCE:
                reason = "model_reversed"
            elif as_of_ts - entry_ts > max_hold:
                reason = "max_hold_timeout"

        if reason:
            await asyncio.to_thread(
                _close_position, pool, trade_id, as_of_ts, current_price, entry_price, direction, bet_amount, reason
            )
        elif peak_return > prev_peak:
            await asyncio.to_thread(_update_peak, pool, trade_id, peak_return)

    if predicted_class not in ("up", "down"):
        return

    # 07/08: tin cay huong cao khong dam bao bien do gia du lon de vuot phi round-trip
    # (da xac nhan thuc te: ~13% lenh 15m dong dung gia vao lenh van lo vi phi) - loc
    # them theo bien do KY VONG (p50) truoc khi coi la dang vao lenh, doc lap voi
    # nguong tin cay huong ben duoi.
    expected_move_ok = abs(p50) >= config.MIN_EXPECTED_RETURN_PCT

    still_open = await asyncio.to_thread(_get_open_positions, pool, symbol)
    should_open = expected_move_ok and (
        (not still_open and confidence >= config.ENTRY_CONFIDENCE)
        or (still_open and confidence >= config.STACK_CONFIDENCE)
    )
    if should_open and not still_open and config.MAX_CONCURRENT_POSITIONS is not None:
        # Mo phong von nho (vd 10 trieu/3d, 1 vi the/lan) - chi ap dung khi mo MA MOI
        # (khong chan nhoi lenh them tren ma dang giu, khong tinh la "them 1 vi the").
        total_open = await asyncio.to_thread(_get_total_open_positions, pool)
        if total_open >= config.MAX_CONCURRENT_POSITIONS:
            log.warning(
                "bo qua mo lenh moi %s: da dat gioi han %d vi the dong thoi",
                symbol, config.MAX_CONCURRENT_POSITIONS,
            )
            should_open = False
    if should_open:
        # Circuit breaker mem: KHONG chan dong/quan ly lenh dang mo (chi chan MO MOI) -
        # tu dong mo lai vao ngay giao dich ke tiep vi moc so sanh luon la "hom nay".
        today_pnl = await asyncio.to_thread(_get_today_realized_pnl, pool)
        if today_pnl <= -config.MAX_DAILY_LOSS_VND:
            log.warning(
                "bo qua mo lenh moi %s: da cham gioi han lo trong ngay (pnl hom nay=%.0f <= -%.0f)",
                symbol, today_pnl, config.MAX_DAILY_LOSS_VND,
            )
            should_open = False
            global _circuit_breaker_alerted_date
            today = as_of_ts.date()
            if _circuit_breaker_alerted_date != today:
                _circuit_breaker_alerted_date = today
                from paper_trading.notify import send_alert

                await send_alert(
                    f"🔴 Circuit breaker paper-trading TRIP: PnL hom nay={today_pnl:.0f} "
                    f"<= -{config.MAX_DAILY_LOSS_VND:.0f} - ngung mo lenh moi (lenh dang mo van duoc quan ly binh thuong)."
                )
    if should_open:
        # Loc thanh khoan: chi chan MO MOI tren ma qua mong (khong anh huong lenh dang mo).
        avg_turnover = await asyncio.to_thread(_get_avg_turnover_20d, pool, symbol)
        if avg_turnover < config.MIN_AVG_TURNOVER_VND:
            log.warning(
                "bo qua mo lenh moi %s: turnover TB 20 phien qua thap (%.0f < %.0f)",
                symbol, avg_turnover, config.MIN_AVG_TURNOVER_VND,
            )
            should_open = False
    bet_amount = 0.0
    if should_open:
        # Phase D: sizing fixed-fractional tren von KHA DUNG thuc te (da tru von dang
        # ket trong lenh mo/dang cho settlement T+2.5) - xem _get_available_cash().
        available_cash = await asyncio.to_thread(_get_available_cash, pool)
        if available_cash <= 0:
            log.warning(
                "bo qua mo lenh moi %s: het von kha dung (available_cash=%.0f)", symbol, available_cash,
            )
            should_open = False
        else:
            bet_amount = available_cash * config.BET_FRACTION_PCT
    if should_open:
        await asyncio.to_thread(
            _open_position, pool, symbol, config.HORIZON, predicted_class, as_of_ts,
            current_price, confidence, p10, p90, bet_amount,
        )


async def run(redis_url: str, dsn: str) -> None:
    r = make_redis_client(redis_url)
    pool = ConnectionPool(dsn, min_size=1, max_size=5, kwargs={"autocommit": True})

    log.info(
        "paper trading engine khoi dong: horizon=%s entry>=%.0f%% stack>=%.0f%% "
        "von_ban_dau=%.0f bet_fraction=%.1f%% settlement=%s max_concurrent=%s",
        config.HORIZON, config.ENTRY_CONFIDENCE * 100, config.STACK_CONFIDENCE * 100,
        config.STARTING_CAPITAL, config.BET_FRACTION_PCT * 100,
        config.SETTLEMENT_ENABLED, config.MAX_CONCURRENT_POSITIONS,
    )

    # Consumer group RIENG theo horizon (29/07) - neu 2 engine (vd 15m + 3d) dung CHUNG 1
    # group, Redis Streams se CHIA message giua cac consumer trong cung group thay vi moi
    # ben nhan du toan bo stream, khien 1 ben mat message danh cho horizon cua chinh no.
    # Dung dung pattern da co o model/inference/feature_consumer.py.
    consumer_group = f"{CG_PAPER_TRADING}-{config.HORIZON}"

    async for message_id, fields in consume_group(r, STREAM_PREDICTIONS, consumer_group, "paper-trading-1"):
        try:
            await _process_message(pool, fields)
            await r.xack(STREAM_PREDICTIONS, consumer_group, message_id)
        except Exception:
            log.exception("loi xu ly message %s, khong ack, se retry", message_id)


if __name__ == "__main__":
    from dotenv import load_dotenv

    load_dotenv()
    logging.basicConfig(level=logging.INFO)
    asyncio.run(run(os.environ["REDIS_URL"], os.environ["DATABASE_URL"]))

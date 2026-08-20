"""Nguon du lieu realtime THAT qua DNSE LightSpeed API (WebSocket, chi doc du
lieu thi truong - khong dat lenh). Tu gop tick (khop lenh) + quote (bid/ask) thanh
nen 1 phut ngay trong code thay vi dung kenh OHLC rieng cua DNSE (chua verify on
dinh - xem ghi chu ben duoi), vi 2 kenh tick/quote da xac nhan chay tot khi test
truc tiep.

QUAN TRONG - cac sai lech giua tai lieu/SDK chinh thuc (`dnse` tren PyPI) va server
that DNSE, phat hien khi test truc tiep ngay 2026-07-27 (KHONG phai loi cua ta -
file nay KHONG dung package `dnse`, tu ket noi WebSocket va parse JSON tho de
tranh cac loi nay):
1. Nonce trong auth message PHAI la STRING, khong phai int, nguoc voi code hien
   tai cua package `dnse` - server tra ve "AUTH_FAILED: signature verification
   failed: nonce is required" neu gui int (xem github.com/dnse-tech/dnse-py issue #1).
2. Message subscribe PHAI bao trong {"action":"subscribe","channels":[...]}, khong
   phai gui thang {"name":...,"symbols":...} nhu package `dnse` dang lam - server
   tra ve "SUBSCRIBE_FAILED: invalid channels field" neu thieu.
3. Field JSON thuc te cua message tick (vd "matchPrice","matchQtty","time":
   {"Seconds":...,"Nanos":...}) khac hoan toan model Pydantic StreamTrade cua
   package `dnse` (tra ve toan None cho moi field).
4. Ten channel bid/ask THAT la "top_price.G1.json" - package `dnse` dung sai
   "tick.G1.json" cho ca subscribe_quotes() (khong bao gio nhan duoc message "T":"q"
   qua duong do). Server chap nhan (tra "subscribed") CA NHUNG TEN CHANNEL SAI/khong
   ton tai ma khong bao loi - phai tu test thuc te (gui tick that) moi biet ten dung,
   khong the tin vao response "subscribed"."""

import asyncio
import hashlib
import hmac
import json
import logging
import math
import statistics
import time
from collections.abc import AsyncIterator
from datetime import datetime, timezone

import websockets

from sources.base import BarEvent, DataSource, NewsEvent

log = logging.getLogger(__name__)

_WS_URL = "wss://ws-openapi.dnse.com.vn/v1/stream?encoding=json"
_RECONNECT_BASE_DELAY = 1.0
_RECONNECT_MAX_DELAY = 30.0
_CONSECUTIVE_FAIL_ALERT_THRESHOLD = 5  # F2: canh bao khi mat ket noi lien tuc tu ~5 lan
_STALE_FLUSH_INTERVAL_SEC = 10  # chu ky kiem tra chot nen "mo coi" (ma it giao dich,
# khong co tick moi de tu kich hoat chot nen truoc do - xem _MinuteBarAggregator)


def _build_auth_message(api_key: str, api_secret: str) -> dict:
    timestamp = int(time.time())
    nonce = str(int(time.time() * 1_000_000))  # BAT BUOC la string - xem ghi chu #1 tren dau file
    payload = f"{api_key}:{timestamp}:{nonce}"
    signature = hmac.new(api_secret.encode(), payload.encode(), hashlib.sha256).hexdigest()
    return {"action": "auth", "api_key": api_key, "signature": signature, "timestamp": timestamp, "nonce": nonce}


class _MinuteBarAggregator:
    """Gop tick khop lenh thanh nen 1 phut: open=gia khop dau tien trong phut,
    high/low=max/min, close=gia khop cuoi cung, volume=tong khoi luong khop.
    Giu them toan bo chuoi (gia, khoi luong) trong phut de tinh 4 thong ke vi cau
    truc luc chot nen (xem _to_bar_event) - du lieu nay CHI co qua tick that (khong
    the tai tao tu OHLCV thuan), la ly do chinh xay dung nguon DNSE thay replay.
    2 duong chot nen (khong duoc trung/mat du lieu giua 2 duong):
    - add_tick(): chot ngay khi thay tick dau tien cua phut TIEP THEO (duong nhanh,
      dung cho ma giao dich thuong xuyen).
    - flush_stale(): chot theo dinh ky cho nen khong co tick moi de tu kich hoat
      (ma it giao dich, hoac ngay truoc khi ngat ket noi)."""

    def __init__(self):
        self._current: dict[str, dict] = {}

    def add_tick(self, symbol: str, price: float, qty: int, ts: datetime) -> BarEvent | None:
        minute_ts = ts.replace(second=0, microsecond=0)
        bar = self._current.get(symbol)
        finished = None
        if bar is not None and bar["minute_ts"] != minute_ts:
            finished = self._to_bar_event(symbol, bar)
            bar = None
        if bar is None:
            self._current[symbol] = {
                "minute_ts": minute_ts, "open": price, "high": price, "low": price, "close": price,
                "volume": qty, "ticks": [(price, qty)], "quotes": [],
            }
        else:
            bar["high"] = max(bar["high"], price)
            bar["low"] = min(bar["low"], price)
            bar["close"] = price
            bar["volume"] += qty
            bar["ticks"].append((price, qty))
        return finished

    def add_quote(
        self, symbol: str, bid_price: float, bid_qty: int, offer_price: float, offer_qty: int, ts: datetime
    ) -> BarEvent | None:
        """Ghi nhan 1 snapshot bid/ask (top-of-book) vao nen dang gop cua dung phut.
        Quote KHONG tu tao nen moi (chi tick moi quyet dinh open/high/low/close) -
        neu chua co tick nao mo nen cho phut nay, bo qua snapshot nay (hiem gap vi
        quote va tick deu ra lien tuc cho ma dang theo doi)."""
        minute_ts = ts.replace(second=0, microsecond=0)
        bar = self._current.get(symbol)
        if bar is None:
            return None
        if bar["minute_ts"] != minute_ts:
            finished = self._to_bar_event(symbol, bar)
            del self._current[symbol]
            return finished
        bar["quotes"].append((bid_price, bid_qty, offer_price, offer_qty))
        return None

    def flush_stale(self, cutoff_minute: datetime) -> list[BarEvent]:
        finished = []
        for symbol, bar in list(self._current.items()):
            if bar["minute_ts"] < cutoff_minute:
                finished.append(self._to_bar_event(symbol, bar))
                del self._current[symbol]
        return finished

    def peek(self, symbol: str) -> BarEvent | None:
        """Snapshot nen DANG hinh thanh (chua chot) - dung cho stream_live_bars(),
        khong xoa khoi state (khac flush_stale/add_tick, khong "tieu thu" du lieu)."""
        bar = self._current.get(symbol)
        return self._to_bar_event(symbol, bar) if bar is not None else None

    @staticmethod
    def _to_bar_event(symbol: str, bar: dict) -> BarEvent:
        ticks = bar["ticks"]
        trade_count = len(ticks)
        avg_trade_size = bar["volume"] / trade_count

        # Bien dong trong-nen: do lech chuan cua log-return giua cac tick lien tiep -
        # can >=2 tick moi co it nhat 1 buoc return de tinh, nguoc lai de None (khong
        # phai 0.0 - "khong du du lieu" khac "khong bien dong", tranh danh lua model).
        intra_bar_volatility = None
        if trade_count >= 2:
            log_returns = [
                math.log(ticks[i][0] / ticks[i - 1][0])
                for i in range(1, trade_count)
                if ticks[i - 1][0] > 0 and ticks[i][0] > 0
            ]
            if log_returns:
                intra_bar_volatility = statistics.pstdev(log_returns) if len(log_returns) > 1 else 0.0

        # Mat can bang mua/ban suy ra qua tick rule (gia khop tang so voi tick truoc
        # = ben mua chu dong, giam = ben ban chu dong) - server khong tra san co "side".
        buy_vol = sum(ticks[i][1] for i in range(1, trade_count) if ticks[i][0] > ticks[i - 1][0])
        sell_vol = sum(ticks[i][1] for i in range(1, trade_count) if ticks[i][0] < ticks[i - 1][0])
        directional_vol = buy_vol + sell_vol
        order_flow_imbalance = (buy_vol - sell_vol) / directional_vol if directional_vol > 0 else None

        # Spread/mat can bang so lenh - trung binh cac snapshot bid/ask (top-of-book)
        # nhan duoc trong phut (xem add_quote) - None neu khong co snapshot nao (ma
        # chua dang ky kenh quote, hoac chua nhan duoc trong phut nay).
        quote_spread = None
        quote_imbalance = None
        quotes = bar.get("quotes") or []
        if quotes:
            spreads = []
            imbalances = []
            for bid_p, bid_q, offer_p, offer_q in quotes:
                mid = (bid_p + offer_p) / 2
                if mid > 0:
                    spreads.append((offer_p - bid_p) / mid)
                total_q = bid_q + offer_q
                if total_q > 0:
                    imbalances.append((bid_q - offer_q) / total_q)
            quote_spread = statistics.fmean(spreads) if spreads else None
            quote_imbalance = statistics.fmean(imbalances) if imbalances else None

        return BarEvent(
            symbol=symbol, ts=bar["minute_ts"], open=bar["open"], high=bar["high"], low=bar["low"],
            close=bar["close"], volume=bar["volume"], interval="1m",
            trade_count=trade_count, avg_trade_size=avg_trade_size,
            intra_bar_volatility=intra_bar_volatility, order_flow_imbalance=order_flow_imbalance,
            quote_spread=quote_spread, quote_imbalance=quote_imbalance,
        )


class _DayBarTracker:
    """Nen NGAY 'hom nay' dang chay tu tick that - CHI danh cho stream_live_bars
    (UI xem truoc nen ngay dang hinh thanh), KHONG BAO GIO vao stream_bars/ghi DB -
    nguon '1d' chinh thuc van la backfill/replay (xem ghi chu dau file), tranh
    2 nguon cung ghi 1 hang gay xung dot. ts neo o 07:00 UTC dung ngay (= 14:00 VN)
    - da doi chieu voi bang bars hien co, day la quy uoc vnstock/backfill dang dung,
    BAT BUOC khop dung de nen "hom nay" nam DUNG vi tri tren truc thoi gian, khong
    tao ra 1 diem lech rieng."""

    _ANCHOR_HOUR_UTC = 7

    def __init__(self):
        self._current: dict[str, dict] = {}

    def add_tick(self, symbol: str, price: float, qty: int, ts: datetime) -> BarEvent:
        day_ts = ts.replace(hour=self._ANCHOR_HOUR_UTC, minute=0, second=0, microsecond=0)
        bar = self._current.get(symbol)
        if bar is None or bar["day_ts"] != day_ts:
            bar = {"day_ts": day_ts, "open": price, "high": price, "low": price, "close": price, "volume": qty}
        else:
            bar["high"] = max(bar["high"], price)
            bar["low"] = min(bar["low"], price)
            bar["close"] = price
            bar["volume"] += qty
        self._current[symbol] = bar
        return BarEvent(
            symbol=symbol, ts=bar["day_ts"], open=bar["open"], high=bar["high"], low=bar["low"],
            close=bar["close"], volume=bar["volume"], interval="1d",
        )


_LIVE_QUEUE_MAXSIZE = 200  # chi de UI, cu tran thi bo snapshot cu nhat - khong can day du


class DNSESource(DataSource):
    """Data source ket noi LightSpeed API cua DNSE (dang ky qua developers.dnse.com.vn
    -> Entrade X -> Thong tin tai khoan -> LightSpeed API). Chi doc du lieu thi truong
    cong khai (tick khop lenh), KHONG dat lenh - api_key/api_secret chi can quyen doc.

    CHI 1 ket noi WebSocket duy nhat toi DNSE (khoi dong trong connect()), tick nhan
    duoc dua vao 2 duong doc lap: hang doi nen DA CHOT (stream_bars - ghi DB/train)
    va hang doi snapshot nen DANG hinh thanh (stream_live_bars - UI-only, xem base.py)."""

    def __init__(self, api_key: str, api_secret: str, symbols: list[str]):
        self._api_key = api_key
        self._api_secret = api_secret
        self._symbols = symbols
        self._bars_queue: asyncio.Queue[BarEvent] = asyncio.Queue()
        self._live_queue: asyncio.Queue[BarEvent] = asyncio.Queue(maxsize=_LIVE_QUEUE_MAXSIZE)
        self._started = False

    async def connect(self) -> None:
        if self._started:
            return
        self._started = True
        aggregator = _MinuteBarAggregator()
        day_tracker = _DayBarTracker()
        asyncio.create_task(self._flush_timer(aggregator))
        asyncio.create_task(self._consume_ws(aggregator, day_tracker))

    def _put_live_nowait(self, bar: BarEvent) -> None:
        if self._live_queue.full():
            try:
                self._live_queue.get_nowait()  # bo snapshot cu nhat, uu tien du lieu moi nhat
            except asyncio.QueueEmpty:
                pass
        try:
            self._live_queue.put_nowait(bar)
        except asyncio.QueueFull:
            pass

    async def _flush_timer(self, aggregator: _MinuteBarAggregator) -> None:
        while True:
            await asyncio.sleep(_STALE_FLUSH_INTERVAL_SEC)
            cutoff = datetime.now(timezone.utc).replace(second=0, microsecond=0)
            for bar in aggregator.flush_stale(cutoff):
                await self._bars_queue.put(bar)

    async def _consume_ws(self, aggregator: _MinuteBarAggregator, day_tracker: _DayBarTracker) -> None:
        attempt = 0
        while True:
            try:
                async with websockets.connect(_WS_URL, ssl=True) as ws:
                    await ws.recv()  # welcome message
                    await ws.send(json.dumps(_build_auth_message(self._api_key, self._api_secret)))
                    auth_resp = json.loads(await ws.recv())
                    if auth_resp.get("action") != "auth_success":
                        raise RuntimeError(f"DNSE xac thuc that bai: {auth_resp}")
                    log.info("DNSE: xac thuc thanh cong, dang ky %d ma", len(self._symbols))
                    attempt = 0
                    await ws.send(json.dumps({
                        "action": "subscribe",
                        "channels": [
                            {"name": "tick.G1.json", "symbols": self._symbols},
                            {"name": "top_price.G1.json", "symbols": self._symbols},
                        ],
                    }))

                    async for raw in ws:
                        msg = json.loads(raw)
                        action = msg.get("action")
                        if action == "ping":
                            await ws.send(json.dumps({"action": "pong"}))
                            continue
                        if action == "error":
                            log.warning("DNSE bao loi: %s", msg)
                            continue

                        msg_type = msg.get("T")
                        if msg_type == "t":
                            symbol = msg.get("symbol")
                            price = msg.get("matchPrice")
                            qty = msg.get("matchQtty")
                            t = msg.get("time") or {}
                            if symbol is None or price is None or qty is None or "Seconds" not in t:
                                continue
                            ts = datetime.fromtimestamp(t["Seconds"], tz=timezone.utc)
                            finished = aggregator.add_tick(symbol, float(price), int(qty), ts)
                            if finished is not None:
                                await self._bars_queue.put(finished)
                            live_snapshot = aggregator.peek(symbol)
                            if live_snapshot is not None:
                                self._put_live_nowait(live_snapshot)
                            self._put_live_nowait(day_tracker.add_tick(symbol, float(price), int(qty), ts))
                        elif msg_type == "q":
                            symbol = msg.get("symbol")
                            bid = msg.get("bid") or []
                            offer = msg.get("offer") or []
                            t = msg.get("time") or {}
                            if symbol is None or not bid or not offer or "Seconds" not in t:
                                continue
                            ts = datetime.fromtimestamp(t["Seconds"], tz=timezone.utc)
                            finished = aggregator.add_quote(
                                symbol, float(bid[0]["price"]), int(bid[0]["qtty"]),
                                float(offer[0]["price"]), int(offer[0]["qtty"]), ts,
                            )
                            if finished is not None:
                                await self._bars_queue.put(finished)
                            live_snapshot = aggregator.peek(symbol)
                            if live_snapshot is not None:
                                self._put_live_nowait(live_snapshot)
            except Exception as exc:
                # Bat RONG (khong chi ConnectionClosed/OSError) - da xac nhan thuc te
                # websockets.exceptions.InvalidStatus (vd server tra HTTP 502 luc handshake)
                # KHONG phai subclass cua 2 loai tren, se thoat khoi vong lap va CHET HAN
                # task nay (khong bao gio reconnect lai) neu chi bat 2 loai cu - gay mat
                # nguon gia that ca ngay ma khong co dau hieu container "chet" (van "Up").
                # Cap attempt truoc khi tinh 2**attempt - da xac nhan thuc te: mat mang
                # KEO DAI (vd EC2 treo/reboot) khien attempt tang khong gioi han, toi 1 luc
                # 2**attempt qua lon de convert sang float (OverflowError), lam CHET HAN
                # vong lap reconnect (giong loai loi da ghi chu o tren). 10 la du (2**10=1024s
                # da vuot xa _RECONNECT_MAX_DELAY=30s tu lau, tang nua khong co tac dung gi).
                attempt = min(attempt + 1, 10)
                delay = min(_RECONNECT_BASE_DELAY * (2**attempt), _RECONNECT_MAX_DELAY)
                log.warning("DNSE mat ket noi (%s), thu lai sau %.1fs", exc, delay)
                # F2: canh bao khi mat ket noi KEO DAI (nhieu lan lien tuc), khong phai
                # 1 lan reconnect binh thuong - _CONSECUTIVE_FAIL_ALERT_THRESHOLD lan lien
                # tuc ma chua co lan `attempt = 0` (auth thanh cong) nao xen giua.
                if attempt == _CONSECUTIVE_FAIL_ALERT_THRESHOLD:
                    from notify import send_alert

                    await send_alert(
                        f"🔴 DNSE mat ket noi {attempt} lan lien tuc (loi gan nhat: {exc}) - "
                        f"feed gia realtime co the dang gian doan keo dai."
                    )
                await asyncio.sleep(delay)

    async def stream_bars(self) -> AsyncIterator[BarEvent]:
        while True:
            yield await self._bars_queue.get()

    async def stream_live_bars(self) -> AsyncIterator[BarEvent]:
        while True:
            yield await self._live_queue.get()

    async def stream_news(self) -> AsyncIterator[NewsEvent]:
        # Tin tuc van do news_persister/crawler rieng dam nhan (doc lap voi nguon gia,
        # xem ghi chu tuong tu trong replay_source.py).
        return
        yield  # pragma: no cover

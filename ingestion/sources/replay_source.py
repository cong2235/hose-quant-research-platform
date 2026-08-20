"""Phat lai du lieu lich su da co trong DB nhu the no dang toi realtime.
Day la 'ba do' cho Phase 1-5: output giong het 1 broker feed that ve mat cau truc,
nen toan bo pipeline phia sau (persister, feature_consumer, inference, UI)
khong phan biet duoc dang chay voi du lieu that hay du lieu phat lai.

Chi phat lai 1 cua so gan nhat (window_days) va DICH moc thoi gian de noi tiep
ngay sau bar that cuoi cung trong DB - neu phat lai nguyen tu 2022 (ts that),
UI da tai lich su qua REST toi ngay moi nhat se coi moi bar phat lai la "cu hon"
va bo qua vinh vien (xem lastPlottedTime guard o CandlestickChart.tsx). Khi het
cua so se lap lai (loop) de demo chay lien tuc ma khong can can thiep thu cong -
day la du lieu tong hop (khong phai phien giao dich that) nen KHONG dung ket qua
replay o che do lap nay lam du lieu train lai model.

QUAN TRONG: khong duoc phat bar co ts VUOT QUA thoi gian thuc hien tai (dong ho
that) - neu khong, sau vai vong lap toc do cao, ngay hien thi tren UI se "chay
truoc" ngay that (vd may dang la 23/07 nhung chart hien 24/07), gay hieu lam la
du lieu sai. Vi vay sau khi da bat kip dong ho that (thuong chi mat vai giay/phut
o dau vi bat dau ngay sau bar that cuoi), stream_bars() se tu dong cho (throttle)
de moi bar chi duoc phat dung luc ts cua no <= now that - hieu ung: ban dau phat
nhanh de "bat kip hien tai", sau do tu nhien chay o toc do 1x thoi gian thuc,
giong het 1 nguon du lieu that dang chay."""

import asyncio
import logging
from collections.abc import AsyncIterator
from datetime import datetime, timedelta, timezone

import psycopg

from sources.base import BarEvent, DataSource, NewsEvent

log = logging.getLogger(__name__)


class ReplaySource(DataSource):
    def __init__(
        self,
        dsn: str,
        symbols: list[str],
        speed: float = 60.0,
        interval: str = "1d",
        window_days: int = 60,
        loop: bool = True,
        max_sim_gap_sec: float | None = None,
    ):
        """speed: he so tang toc so voi khoang cach thoi gian that giua 2 bar lien tiep.
        vd bar cach nhau 1 ngay, speed=60 -> phat sau ~24h/60 = 24 phut.
        window_days: chi lay du lieu that trong N ngay gan nhat lam "kich ban" phat lai,
        roi dich thoi gian de noi tiep ngay sau bar that cuoi cung va lap lai vo han.
        max_sim_gap_sec: gioi han tren cho 1 lan sleep giua 2 bar - bat buoc voi bar phut
        (interval='1m') vi khoang nghi qua dem/giua phien that (hang gio) se chia cho speed
        van con rat lon, khong cap se lam luong phat lai "dung hinh" hang gio moi vong lap."""
        self._dsn = dsn
        self._symbols = symbols
        self._speed = speed
        self._interval = interval
        self._window_days = window_days
        self._loop = loop
        self._max_sim_gap_sec = max_sim_gap_sec

    async def connect(self) -> None:
        pass

    def _next_tick_gap(self) -> timedelta:
        """Khoang cach gia dinh truoc bar dau tien cua 1 vong phat lai, de bar dau
        noi tiep ngay sau bar that cuoi cung (khong tao khoang trong/chong lan)."""
        return timedelta(minutes=1) if self._interval == "1m" else timedelta(days=1)

    async def stream_bars(self) -> AsyncIterator[BarEvent]:
        rows = self._load_window_rows()
        if not rows:
            return

        anchor = self._last_real_ts()  # bar that cuoi cung trong DB (khong chi trong window)
        while True:
            prev_ts: datetime | None = None
            last_shifted_ts = anchor
            for symbol, ts, o, h, low, c, v in rows:
                if prev_ts is None:
                    gap_td = self._next_tick_gap()
                else:
                    gap_td = ts - prev_ts
                    sim_gap = max(gap_td.total_seconds() / self._speed, 0.0)
                    if self._max_sim_gap_sec is not None:
                        if sim_gap > self._max_sim_gap_sec:
                            # Gap that qua lon (qua dem/cuoi tuan/nghi le) - coi la ranh
                            # gioi phien, thu gon CA moc thoi gian bar ve 1 buoc nho
                            # (next_tick_gap), khong chi thoi gian cho. Neu chi cap thoi
                            # gian cho (sim_gap) ma VAN giu nguyen gap that cho moc thoi
                            # gian (ts + shift kieu cu), last_shifted_ts se nhay xa ve
                            # tuong lai va kich hoat nhanh "khong phat bar tuong lai" ben
                            # duoi VOI THOI GIAN CHO KHONG BI CAP - treo hang gio/ngay
                            # (bug thuc te da gap: ingestion-intraday dung hinh ~13 tieng
                            # moi khi phat lai di qua 1 ranh gioi phien/cuoi tuan).
                            gap_td = self._next_tick_gap()
                        sim_gap = min(sim_gap, self._max_sim_gap_sec)
                    if sim_gap > 0:
                        await asyncio.sleep(sim_gap)
                prev_ts = ts
                last_shifted_ts = last_shifted_ts + gap_td

                # Khong bao gio phat bar "trong tuong lai" so voi dong ho that -
                # neu phat lai da chay nhanh hon thoi gian thuc, dung lai cho toi
                # dung luc thay vi phat ngay (tranh UI hien thi ngay sai/vuot hien tai).
                now = datetime.now(timezone.utc)
                if last_shifted_ts > now:
                    await asyncio.sleep((last_shifted_ts - now).total_seconds())

                yield BarEvent(
                    symbol=symbol, ts=last_shifted_ts, open=o, high=h, low=low, close=c, volume=v, interval=self._interval
                )
            if not self._loop:
                return
            anchor = last_shifted_ts

    async def stream_news(self) -> AsyncIterator[NewsEvent]:
        # Replay khong phat lai tin tuc; news_persister/crawler chay doc lap
        # va nap tin that theo thoi gian thuc kể cả khi dang o che do replay.
        return
        yield  # pragma: no cover

    def _last_real_ts(self) -> datetime:
        with psycopg.connect(self._dsn) as conn, conn.cursor() as cur:
            cur.execute("SELECT MAX(ts) FROM bars WHERE interval = %s", (self._interval,))
            (max_ts,) = cur.fetchone()
            return max_ts

    def _load_window_rows(self):
        placeholders = ", ".join(["%s"] * len(self._symbols))
        with psycopg.connect(self._dsn) as conn, conn.cursor() as cur:
            cur.execute(
                f"""SELECT symbol, ts, open, high, low, close, volume
                    FROM bars
                    WHERE interval = %s AND symbol IN ({placeholders})
                      AND ts >= (SELECT MAX(ts) FROM bars WHERE interval = %s) - %s::interval
                    ORDER BY ts ASC""",
                (self._interval, *self._symbols, self._interval, f"{self._window_days} days"),
            )
            return cur.fetchall()

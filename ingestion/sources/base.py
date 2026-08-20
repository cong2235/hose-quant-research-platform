from abc import ABC, abstractmethod
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import datetime


@dataclass(frozen=True, slots=True)
class BarEvent:
    symbol: str
    ts: datetime
    open: float
    high: float
    low: float
    close: float
    volume: int
    interval: str  # '1d', '1m', ...
    # Thong ke vi cau truc tu tick that - chi DNSESource dien (None o moi nguon khac,
    # vd ReplaySource) - xem model/features/schema.py cho feature dan xuat.
    trade_count: int | None = None
    avg_trade_size: float | None = None
    intra_bar_volatility: float | None = None
    order_flow_imbalance: float | None = None
    # Spread/mat can bang so lenh tu snapshot bid/ask that (kenh top_price.G1.json) -
    # chi DNSESource dien.
    quote_spread: float | None = None
    quote_imbalance: float | None = None


@dataclass(frozen=True, slots=True)
class NewsEvent:
    url: str
    source: str
    title: str
    body: str
    published_at: datetime
    tickers: list[str]


class DataSource(ABC):
    """Adapter boundary: every price/news provider (vnstock replay, real broker
    WebSocket, a future international provider) implements this and nothing
    downstream of `publisher.py` needs to know which one is in use."""

    @abstractmethod
    async def connect(self) -> None: ...

    @abstractmethod
    async def stream_bars(self) -> AsyncIterator[BarEvent]: ...

    @abstractmethod
    async def stream_news(self) -> AsyncIterator[NewsEvent]: ...

    async def stream_live_bars(self) -> AsyncIterator[BarEvent]:
        """Snapshot nen dang hinh thanh (chua dong, gia tri con doi lien tuc) -
        CHI de UI hien thi muot nhu san giao dich that, KHONG duoc ghi vao DB hay
        dung de train (xem publisher.py::STREAM_PRICES_LIVE). Mac dinh rong -
        chi nguon co du lieu tick that (vd DNSESource) moi can override."""
        return
        yield  # pragma: no cover

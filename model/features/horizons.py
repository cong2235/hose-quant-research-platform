"""Cau hinh trung tam cho tat ca horizon du doan dang chay song song (3d, 15m, ...).
Moi noi khac (dataset.py, feature_consumer.py, service.py, scheduler.py) tra cuu
qua day thay vi hard-code interval/so bar rai rac - tranh lech cau hinh giua cac module."""

from dataclasses import dataclass
from datetime import datetime, timedelta

from features.calendar import add_trading_days


@dataclass(frozen=True)
class HorizonSpec:
    interval: str  # '1d' hoac '1m' - phai khop voi cot `interval` trong bang `bars`
    bars: int  # so bar tien ve phia truoc lam nhan/target (positional, xem labeling.py)
    corp_action_lookahead: timedelta  # cua so nhin truoc GDKHQ - doc lap voi horizon vi ngay GDKHQ chi co do phan giai theo ngay
    val_days: int  # do sau tap validation walk-forward (xem dataset.py::walk_forward_split)


HORIZONS: dict[str, HorizonSpec] = {
    "3d": HorizonSpec(interval="1d", bars=3, corp_action_lookahead=timedelta(days=3), val_days=60),
    "15m": HorizonSpec(interval="1m", bars=15, corp_action_lookahead=timedelta(days=1), val_days=14),
}


def target_ts_for(horizon_label: str, as_of_ts: datetime) -> datetime:
    """Thoi diem du doan huong toi, dung de hien thi (ghost overlay) va tinh label_actuals."""
    spec = HORIZONS[horizon_label]
    if spec.interval == "1d":
        return add_trading_days(as_of_ts, spec.bars)
    return as_of_ts + timedelta(minutes=spec.bars)

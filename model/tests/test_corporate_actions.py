import pandas as pd
import pytest

from model.features.corporate_actions import (
    compute_adjustment_factors,
    get_adjusted_close,
    is_corporate_action_day,
)


def _synthetic_bars_with_dividend_drop():
    """10 phien: gia phang 100, tut xuong 95 dung ngay GDKHQ (co tuc 5 VND/CP) roi
    phang lai o 95 - mo phong 1 dot GDKHQ khong co bien dong gia tri thuc nao khac."""
    dates = pd.date_range("2025-01-01", periods=10, freq="B", tz="UTC")
    closes = [100.0] * 5 + [95.0] * 5
    bars = pd.DataFrame({"ts": dates, "close": closes})
    events = pd.DataFrame(
        {
            "exright_date": [dates[5]],
            "value_per_share": [5.0],
            "exercise_ratio": [None],
        }
    )
    return bars, events, dates


def test_adjusted_return_removes_mechanical_dividend_drop():
    bars, events, dates = _synthetic_bars_with_dividend_drop()

    adj_close = get_adjusted_close(bars, events)

    raw_return = bars.set_index("ts")["close"].loc[dates[5]] / bars.set_index("ts")["close"].loc[dates[4]] - 1
    adjusted_return = adj_close.loc[dates[5]] / adj_close.loc[dates[4]] - 1

    assert raw_return == pytest.approx(-0.05)
    assert abs(adjusted_return) < abs(raw_return)
    assert adjusted_return == pytest.approx(0.0, abs=1e-9)  # gia tri thuc khong doi -> adjusted return phai ~0


def test_adjustment_only_affects_dates_before_exright():
    bars, events, dates = _synthetic_bars_with_dividend_drop()

    factors = compute_adjustment_factors(bars, events)
    factors.index = range(len(factors))  # tranh phu thuoc index kieu datetime cho de doc

    # 5 ngay dau (truoc GDKHQ) phai bi dieu chinh (factor != 1)
    assert all(f != 1.0 for f in factors.iloc[:5])
    # tu ngay GDKHQ tro di khong bi dieu chinh boi chinh su kien do
    assert all(f == 1.0 for f in factors.iloc[5:])


def test_is_corporate_action_day_flags_exright_date():
    bars, events, dates = _synthetic_bars_with_dividend_drop()
    flags = is_corporate_action_day(bars["ts"], events)
    assert flags.iloc[5]
    assert not flags.iloc[0]
    assert not flags.iloc[9]

"""Lich giao dich don gian: bo qua T7/CN. Chua tinh ngay nghi le VN cu the -
du bao truoc target_ts co the lech 1-2 ngay quanh cac dip nghi le, chap nhan
duoc o giai doan nay vi chi anh huong hien thi ghost point, khong anh huong
tinh dung cua nhan/feature (labeling.py dung ts thuc te co trong `bars`)."""

from datetime import datetime, timedelta


def add_trading_days(ts: datetime, n: int) -> datetime:
    """Cong n ngay giao dich (bo qua T7/CN) vao ts. n co the am."""
    step = 1 if n >= 0 else -1
    remaining = abs(n)
    current = ts
    while remaining > 0:
        current += timedelta(days=step)
        if current.weekday() < 5:  # 0=Mon .. 4=Fri
            remaining -= 1
    return current

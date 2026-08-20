"""So sanh 1 ma voi benchmark (VN-Index) va voi trung binh nganh cua no.
Cac ham 'wide' nhan DataFrame dang pivot (index=ts, columns=symbol) - dung
chung cho ca return va volume z-score de tranh trung lap logic."""

import pandas as pd


def relative_strength_vs_index(symbol_returns: pd.Series, index_returns: pd.Series) -> pd.Series:
    """Return cua ma tru return cua VN-Index cung ky - duong = manh hon thi truong chung."""
    aligned_index = index_returns.reindex(symbol_returns.index)
    return symbol_returns - aligned_index


def sector_aggregate(metric_wide: pd.DataFrame, sector_of: dict[str, str]) -> pd.DataFrame:
    """metric_wide: index=ts, columns=symbol, values=1 metric bat ky (return, volume z-score...).
    Tra ve DataFrame index=ts, columns=sector, values=trung binh cac ma trong nganh do tai moi ts."""
    by_sector: dict[str, list[str]] = {}
    for symbol, sector in sector_of.items():
        by_sector.setdefault(sector, []).append(symbol)

    result = {}
    for sector, symbols in by_sector.items():
        cols = [s for s in symbols if s in metric_wide.columns]
        if cols:
            result[sector] = metric_wide[cols].mean(axis=1)
    return pd.DataFrame(result)


def sector_metric_for_symbol(sector_wide: pd.DataFrame, sector_of: dict[str, str], symbol: str) -> pd.Series:
    """Lay lai cot metric-nganh ung voi 1 ma cu the, de ghep vao feature row cua ma do."""
    sector = sector_of.get(symbol)
    if sector is None or sector not in sector_wide.columns:
        return pd.Series(dtype=float)
    return sector_wide[sector]

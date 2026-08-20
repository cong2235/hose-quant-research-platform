import { useEffect, useRef, useState } from "react";
import { createChart, LineSeries, type IChartApi, type ISeriesApi, type UTCTimestamp } from "lightweight-charts";
import {
  fetchLiveBySymbol,
  fetchLivePositions,
  fetchLiveSummary,
  type BacktestResult,
  type LivePosition,
  type LiveSymbolStat,
} from "../api/client";

interface Props {
  horizon: string;
}

function formatVnd(v: number): string {
  return v.toLocaleString("vi-VN", { maximumFractionDigits: 0 }) + "đ";
}

const EXIT_REASON_LABEL: Record<string, string> = {
  model_reversed: "Model đổi chiều",
  stop_loss: "Cắt lỗ",
  max_hold_timeout: "Quá hạn giữ lệnh",
  trailing_stop: "Chốt lời theo đỉnh (trailing)",
};

export function LiveTradingSummary({ horizon }: Props) {
  const [period, setPeriod] = useState<"day" | "week">("day");
  const [summary, setSummary] = useState<BacktestResult | null>(null);
  const [positions, setPositions] = useState<LivePosition[] | null>(null);
  const [bySymbol, setBySymbol] = useState<LiveSymbolStat[] | null>(null);

  const chartContainerRef = useRef<HTMLDivElement>(null);
  const chartRef = useRef<IChartApi | null>(null);
  const seriesRef = useRef<ISeriesApi<"Line"> | null>(null);

  useEffect(() => {
    if (!chartContainerRef.current) return;
    const chart = createChart(chartContainerRef.current, {
      width: chartContainerRef.current.clientWidth,
      height: 200,
      layout: { background: { color: "transparent" }, textColor: "#ccc" },
      grid: {
        vertLines: { color: "rgba(128,128,128,0.15)" },
        horzLines: { color: "rgba(128,128,128,0.15)" },
      },
      timeScale: { timeVisible: false },
    });
    const series = chart.addSeries(LineSeries, { color: "#26a69a", lineWidth: 2 });
    chartRef.current = chart;
    seriesRef.current = series;

    const resizeObserver = new ResizeObserver(() => {
      if (chartContainerRef.current) chart.applyOptions({ width: chartContainerRef.current.clientWidth });
    });
    resizeObserver.observe(chartContainerRef.current);

    return () => {
      resizeObserver.disconnect();
      chart.remove();
      chartRef.current = null;
      seriesRef.current = null;
    };
  }, []);

  useEffect(() => {
    let cancelled = false;
    fetchLiveSummary(horizon, period).then((data) => {
      if (cancelled) return;
      setSummary(data);
      if (data.daily.length > 0) {
        const points = [
          { time: (new Date(data.daily[0].date).getTime() / 1000 - 86400) as UTCTimestamp, value: data.starting_capital },
          ...data.daily.map((d) => ({ time: (new Date(d.date).getTime() / 1000) as UTCTimestamp, value: d.capital_after })),
        ];
        seriesRef.current?.setData(points);
        chartRef.current?.timeScale().fitContent();
      }
    });
    return () => {
      cancelled = true;
    };
  }, [horizon, period]);

  useEffect(() => {
    let cancelled = false;
    const load = () => fetchLivePositions(horizon).then((data) => !cancelled && setPositions(data));
    load();
    const interval = setInterval(load, 30_000);
    return () => {
      cancelled = true;
      clearInterval(interval);
    };
  }, [horizon]);

  useEffect(() => {
    let cancelled = false;
    fetchLiveBySymbol(horizon).then((data) => !cancelled && setBySymbol(data));
    return () => {
      cancelled = true;
    };
  }, [horizon]);

  const exitReasonEntries = summary?.exit_reasons ? Object.entries(summary.exit_reasons) : [];
  const exitReasonTotal = exitReasonEntries.reduce((sum, [, n]) => sum + n, 0);

  return (
    <div className="panel">
      <h3 className="section-title">Kết quả mô phỏng đang chạy tự động</h3>
      <div className="disclaimer" style={{ marginBottom: "0.6rem" }}>
        Engine tự mở/giữ/thoát lệnh theo tín hiệu thật, chỉ chồng lệnh khi tín hiệu mới có độ tin cậy cao hơn, tự cắt
        lỗ nếu giá đi ngoài dự đoán ban đầu. Không phải tiền thật.
      </div>

      <div className="horizon-toggle" style={{ marginBottom: "0.8rem" }}>
        <button
          className={`horizon-toggle-btn${period === "day" ? " horizon-toggle-btn-active" : ""}`}
          onClick={() => setPeriod("day")}
        >
          Theo ngày
        </button>
        <button
          className={`horizon-toggle-btn${period === "week" ? " horizon-toggle-btn-active" : ""}`}
          onClick={() => setPeriod("week")}
        >
          Theo tuần
        </button>
      </div>

      {summary && (
        <div className="backtest-summary">
          <div className="backtest-stat">
            <span className="backtest-stat-label">Tổng lệnh đã đóng</span>
            <span className="backtest-stat-value">{summary.total_trades}</span>
          </div>
          <div className="backtest-stat">
            <span className="backtest-stat-label">Thắng / Thua</span>
            <span className="backtest-stat-value">
              {summary.total_wins} / {summary.total_losses}
            </span>
          </div>
          <div className="backtest-stat">
            <span className="backtest-stat-label">Tỷ lệ thắng</span>
            <span className="backtest-stat-value">
              {summary.win_rate != null ? (summary.win_rate * 100).toFixed(1) + "%" : "–"}
            </span>
          </div>
          <div className="backtest-stat">
            <span className="backtest-stat-label">Lãi/lỗ tích lũy (đã trừ phí)</span>
            <span className={`backtest-stat-value ${summary.total_pnl >= 0 ? "watchlist-up" : "watchlist-down"}`}>
              {summary.total_pnl >= 0 ? "+" : ""}
              {formatVnd(summary.total_pnl)}
            </span>
          </div>
          <div className="backtest-stat">
            <span className="backtest-stat-label">Hệ thống vs Buy&amp;Hold VNINDEX</span>
            <span className="backtest-stat-value">
              {summary.return_pct != null ? (summary.return_pct * 100).toFixed(2) + "%" : "–"}
              {" / "}
              {summary.benchmark_return_pct != null ? (summary.benchmark_return_pct * 100).toFixed(2) + "%" : "–"}
            </span>
          </div>
        </div>
      )}

      <div ref={chartContainerRef} style={{ width: "100%", marginTop: "0.8rem" }} />

      {exitReasonEntries.length > 0 && (
        <div className="backtest-summary" style={{ marginTop: "0.6rem", borderTop: "none", paddingTop: 0 }}>
          {exitReasonEntries.map(([reason, count]) => (
            <div className="backtest-stat" key={reason}>
              <span className="backtest-stat-label">{EXIT_REASON_LABEL[reason] ?? reason}</span>
              <span className="backtest-stat-value">
                {count} ({exitReasonTotal > 0 ? ((count / exitReasonTotal) * 100).toFixed(0) : 0}%)
              </span>
            </div>
          ))}
        </div>
      )}

      {summary && summary.daily.length > 0 && (
        <table className="opportunities-table" style={{ marginTop: "0.8rem" }}>
          <thead>
            <tr>
              <th>{period === "day" ? "Ngày" : "Tuần"}</th>
              <th>Lệnh</th>
              <th>Thắng/Thua</th>
              <th>Lãi/lỗ</th>
            </tr>
          </thead>
          <tbody>
            {summary.daily.map((d) => (
              <tr key={d.date}>
                <td style={{ textAlign: "left" }}>{d.date}</td>
                <td>{d.trades}</td>
                <td>
                  {d.wins}/{d.losses}
                </td>
                <td className={d.day_pnl >= 0 ? "watchlist-up" : "watchlist-down"}>
                  {d.day_pnl >= 0 ? "+" : ""}
                  {formatVnd(d.day_pnl)}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
      {summary && summary.daily.length === 0 && (
        <div className="muted-note">Chưa có lệnh nào đóng — engine mới bắt đầu chạy hoặc chưa có tín hiệu đạt ngưỡng.</div>
      )}

      <h3 className="section-title" style={{ marginTop: "1rem" }}>
        Hiệu suất theo mã
      </h3>
      {bySymbol !== null && bySymbol.length === 0 && <div className="muted-note">Chưa có dữ liệu.</div>}
      {bySymbol !== null && bySymbol.length > 0 && (
        <table className="opportunities-table">
          <thead>
            <tr>
              <th>Mã</th>
              <th>Lệnh</th>
              <th>Tỷ lệ thắng</th>
              <th>Lãi/lỗ</th>
            </tr>
          </thead>
          <tbody>
            {bySymbol.map((s) => (
              <tr key={s.symbol}>
                <td style={{ textAlign: "left" }} className="opportunities-symbol">
                  {s.symbol}
                </td>
                <td>{s.trades}</td>
                <td>{s.win_rate != null ? (s.win_rate * 100).toFixed(0) + "%" : "–"}</td>
                <td className={s.pnl >= 0 ? "watchlist-up" : "watchlist-down"}>
                  {s.pnl >= 0 ? "+" : ""}
                  {formatVnd(s.pnl)}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      )}

      <h3 className="section-title" style={{ marginTop: "1rem" }}>
        Vị thế đang mở ({positions?.length ?? 0})
      </h3>
      {positions !== null && positions.length === 0 && <div className="muted-note">Hiện không giữ lệnh nào.</div>}
      {positions !== null && positions.length > 0 && (
        <table className="opportunities-table">
          <thead>
            <tr>
              <th>Mã</th>
              <th>Hướng</th>
              <th>Giá vào</th>
              <th>Tin cậy</th>
            </tr>
          </thead>
          <tbody>
            {positions.map((p, i) => (
              <tr key={`${p.symbol}-${i}`}>
                <td style={{ textAlign: "left" }} className="opportunities-symbol">
                  {p.symbol}
                </td>
                <td className={p.direction === "up" ? "watchlist-up" : "watchlist-down"}>
                  {p.direction === "up" ? "Mua" : "Bán khống"}
                </td>
                <td>{p.entry_price.toFixed(2)}</td>
                <td>{(p.entry_confidence * 100).toFixed(0)}%</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </div>
  );
}

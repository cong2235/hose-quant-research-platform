import { useEffect, useRef, useState } from "react";
import { createChart, LineSeries, type IChartApi, type ISeriesApi, type UTCTimestamp } from "lightweight-charts";
import { runBacktest, type BacktestResult } from "../api/client";

interface Props {
  horizon: string;
}

const CONFIDENCE_OPTIONS = [0.4, 0.6, 0.8];

function formatVnd(v: number): string {
  return v.toLocaleString("vi-VN", { maximumFractionDigits: 0 }) + "đ";
}

export function BacktestPanel({ horizon }: Props) {
  const [minConfidence, setMinConfidence] = useState(0.6);
  const [startingCapital, setStartingCapital] = useState(100_000_000);
  const [betAmount, setBetAmount] = useState(2_000_000);
  const [result, setResult] = useState<BacktestResult | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const chartContainerRef = useRef<HTMLDivElement>(null);
  const chartRef = useRef<IChartApi | null>(null);
  const seriesRef = useRef<ISeriesApi<"Line"> | null>(null);

  useEffect(() => {
    if (!chartContainerRef.current) return;
    const chart = createChart(chartContainerRef.current, {
      width: chartContainerRef.current.clientWidth,
      height: 220,
      layout: { background: { color: "transparent" }, textColor: "#ccc" },
      grid: {
        vertLines: { color: "rgba(128,128,128,0.15)" },
        horzLines: { color: "rgba(128,128,128,0.15)" },
      },
      timeScale: { timeVisible: false },
    });
    const series = chart.addSeries(LineSeries, { color: "#2962ff", lineWidth: 2 });
    chartRef.current = chart;
    seriesRef.current = series;

    const resizeObserver = new ResizeObserver(() => {
      if (chartContainerRef.current) {
        chart.applyOptions({ width: chartContainerRef.current.clientWidth });
      }
    });
    resizeObserver.observe(chartContainerRef.current);

    return () => {
      resizeObserver.disconnect();
      chart.remove();
      chartRef.current = null;
      seriesRef.current = null;
    };
  }, []);

  const handleRun = () => {
    setLoading(true);
    setError(null);
    runBacktest(horizon, minConfidence, startingCapital, betAmount)
      .then((data) => {
        setResult(data);
        const points = [
          { time: (new Date(data.daily[0]?.date ?? Date.now()).getTime() / 1000 - 86400) as UTCTimestamp, value: data.starting_capital },
          ...data.daily.map((d) => ({ time: (new Date(d.date).getTime() / 1000) as UTCTimestamp, value: d.capital_after })),
        ];
        seriesRef.current?.setData(points);
        chartRef.current?.timeScale().fitContent();
      })
      .catch(() => setError("Không chạy được mô phỏng, thử lại sau."))
      .finally(() => setLoading(false));
  };

  return (
    <div className="panel">
      <h3 className="section-title">Mô phỏng giao dịch (paper trading)</h3>
      <div className="disclaimer" style={{ marginBottom: "0.6rem" }}>
        Chạy trên dữ liệu lịch sử ĐÃ CÓ kết quả thật — mô phỏng "nếu đã theo đúng tín hiệu hệ thống đưa ra", không
        phải tiền thật, chưa tính phí giao dịch/trượt giá.
      </div>

      <div className="backtest-controls">
        <label className="backtest-field">
          Ngưỡng tin cậy
          <select value={minConfidence} onChange={(e) => setMinConfidence(Number(e.target.value))}>
            {CONFIDENCE_OPTIONS.map((c) => (
              <option key={c} value={c}>
                ≥{(c * 100).toFixed(0)}%
              </option>
            ))}
          </select>
        </label>
        <label className="backtest-field">
          Vốn ban đầu
          <input
            type="number"
            value={startingCapital}
            step={1_000_000}
            onChange={(e) => setStartingCapital(Number(e.target.value))}
          />
        </label>
        <label className="backtest-field">
          Mỗi lệnh
          <input type="number" value={betAmount} step={100_000} onChange={(e) => setBetAmount(Number(e.target.value))} />
        </label>
        <button className="chat-send-btn" onClick={handleRun} disabled={loading}>
          {loading ? "Đang chạy…" : "Chạy mô phỏng"}
        </button>
      </div>

      {error && <div className="chat-error">{error}</div>}

      <div ref={chartContainerRef} style={{ width: "100%", marginTop: "0.8rem" }} />

      {result && (
        <>
          <div className="backtest-summary">
            <div className="backtest-stat">
              <span className="backtest-stat-label">Tổng lệnh</span>
              <span className="backtest-stat-value">{result.total_trades}</span>
            </div>
            <div className="backtest-stat">
              <span className="backtest-stat-label">Thắng / Thua</span>
              <span className="backtest-stat-value">
                {result.total_wins} / {result.total_losses}
              </span>
            </div>
            <div className="backtest-stat">
              <span className="backtest-stat-label">Tỷ lệ thắng</span>
              <span className="backtest-stat-value">
                {result.win_rate != null ? (result.win_rate * 100).toFixed(1) + "%" : "–"}
              </span>
            </div>
            <div className="backtest-stat">
              <span className="backtest-stat-label">Vốn cuối</span>
              <span className={`backtest-stat-value ${result.total_pnl >= 0 ? "watchlist-up" : "watchlist-down"}`}>
                {formatVnd(result.final_capital)}
              </span>
            </div>
            <div className="backtest-stat">
              <span className="backtest-stat-label">Lãi/lỗ</span>
              <span className={`backtest-stat-value ${result.total_pnl >= 0 ? "watchlist-up" : "watchlist-down"}`}>
                {result.total_pnl >= 0 ? "+" : ""}
                {formatVnd(result.total_pnl)} (
                {result.return_pct != null ? (result.return_pct * 100).toFixed(1) + "%" : "–"})
              </span>
            </div>
          </div>

          {result.daily.length === 0 && (
            <div className="muted-note" style={{ marginTop: "0.6rem" }}>
              Không có lệnh nào đạt ngưỡng tin cậy này trong dữ liệu lịch sử hiện có.
            </div>
          )}
        </>
      )}
    </div>
  );
}

import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  fetchCompanyInfo,
  fetchNews,
  fetchPredictions,
  fetchPrices,
  fetchSectors,
  HORIZON_INTERVAL,
  type Bar,
  type CompanyInfo as CompanyInfoType,
  type NewsItem,
  type PredictionItem,
  type SectorInfo,
} from "../api/client";
import { CandlestickChart, type CandlestickChartHandle } from "../components/CandlestickChart";
import { SectorPanel } from "../components/SectorPanel";
import { NewsFeed } from "../components/NewsFeed";
import { CompanyInfo } from "../components/CompanyInfo";
import { PredictionExplanation } from "../components/PredictionExplanation";
import { WatchlistStrip } from "../components/WatchlistStrip";
import { AccuracyBadge } from "../components/AccuracyBadge";
import { ChatPanel } from "../components/ChatPanel";
import { OpportunitiesPanel } from "../components/OpportunitiesPanel";
import { BacktestPanel } from "../components/BacktestPanel";
import { LiveTradingSummary } from "../components/LiveTradingSummary";
import { useRealtimeStream, type RealtimeBar, type RealtimePrediction } from "../hooks/useRealtimeStream";

const HORIZONS = [
  { value: "15m", label: "Nhanh (15 phút)" },
  { value: "3d", label: "Dài hạn (3 ngày)" },
];

export function Dashboard() {
  const [sectors, setSectors] = useState<SectorInfo[]>([]);
  const [selectedSymbol, setSelectedSymbol] = useState<string | null>(null);
  const [horizon, setHorizon] = useState("3d");
  const [bars, setBars] = useState<Bar[]>([]);
  const [news, setNews] = useState<NewsItem[]>([]);
  const [latestPrediction, setLatestPrediction] = useState<PredictionItem | null>(null);
  const [companyInfo, setCompanyInfo] = useState<CompanyInfoType | null>(null);
  const [companyLoading, setCompanyLoading] = useState(false);
  const chartRef = useRef<CandlestickChartHandle>(null);

  const interval = HORIZON_INTERVAL[horizon] ?? "1d";
  const sectorSymbols = useMemo(
    () => sectors.find((s) => s.symbols.includes(selectedSymbol ?? ""))?.symbols ?? [],
    [sectors, selectedSymbol]
  );

  useEffect(() => {
    fetchSectors().then((data) => {
      setSectors(data);
      if (data.length > 0 && data[0].symbols.length > 0) {
        setSelectedSymbol(data[0].symbols[0]);
      }
    });
  }, []);

  useEffect(() => {
    if (!selectedSymbol) return;
    // co the co 2 lan chon ma/doi horizon lien tiep truoc khi fetch dau xong -
    // neu khong co co nay, fetch cu tra ve sau se ghi de len du lieu dang chon dung.
    let cancelled = false;

    fetchPrices(selectedSymbol, interval === "1m" ? 300 : 90, interval).then((data) => {
      if (cancelled) return;
      setBars(data);
      const lastRealTs = data.length > 0 ? new Date(data[data.length - 1].time).getTime() : 0;

      fetchPredictions(selectedSymbol, horizon).then((preds) => {
        if (cancelled) return;
        // predictions_log tra ve ca du doan CU (target_ts da qua, tu nhung as_of_ts
        // trong qua khu khi replay chay qua) - chi ve len chart nhung du doan CHUA
        // duoc xac nhan boi du lieu that (target_ts con o tuong lai so voi bar that
        // cuoi cung), neu khong duong ghost se noi hang chuc diem lich su rai rac
        // thanh 1 duong ngoang ngoeo xuyen suot ca chart (bug da gap thuc te).
        const pending = preds.filter((p) => new Date(p.target_ts).getTime() > lastRealTs);
        chartRef.current?.setGhostData(pending);
        setLatestPrediction(preds.length > 0 ? preds[preds.length - 1] : null);
      });
    });
    fetchNews(selectedSymbol).then((data) => {
      if (cancelled) return;
      if (data.length > 0) {
        setNews(data);
        return;
      }
      // chua co tin rieng cho ma nay (crawler moi chay it lan, tin con thua) -
      // hien tin thi truong chung thay vi de trong, danh dau ro de khong gay hieu lam
      fetchNews(undefined, 10).then((general) => {
        if (!cancelled) setNews(general.map((n) => ({ ...n, isMarketWide: true })));
      });
    });

    setCompanyLoading(true);
    setCompanyInfo(null);
    fetchCompanyInfo(selectedSymbol)
      .then((data) => {
        if (!cancelled) setCompanyInfo(data);
      })
      .catch(() => {
        if (!cancelled) setCompanyInfo(null);
      })
      .finally(() => {
        if (!cancelled) setCompanyLoading(false);
      });

    return () => {
      cancelled = true;
    };
  }, [selectedSymbol, horizon, interval]);

  const handleBar = useCallback(
    (bar: RealtimeBar) => {
      if (bar.symbol !== selectedSymbol || bar.interval !== interval) return;
      chartRef.current?.updateBar(bar);
    },
    [selectedSymbol, interval]
  );

  const handlePrediction = useCallback(
    (pred: RealtimePrediction) => {
      if (pred.symbol !== selectedSymbol || pred.horizon !== horizon) return;
      chartRef.current?.updatePrediction(pred);
      setLatestPrediction({
        as_of_ts: pred.as_of_ts,
        target_ts: pred.target_ts,
        predicted_class: pred.predicted_class,
        class_probs: { up: pred.prob_up, flat: pred.prob_flat, down: pred.prob_down },
        predicted_return_p10: pred.predicted_return_p10,
        predicted_return_p50: pred.predicted_return_p50,
        predicted_return_p90: pred.predicted_return_p90,
        predicted_price_p10: pred.predicted_price_p10,
        predicted_price_p50: pred.predicted_price_p50,
        predicted_price_p90: pred.predicted_price_p90,
        explanation: pred.explanation,
      });
    },
    [selectedSymbol, horizon]
  );

  useRealtimeStream(handleBar, handlePrediction);

  return (
    <div className="dashboard-layout">
      <aside className="panel">
        <h3 className="section-title">Nhóm ngành</h3>
        <SectorPanel sectors={sectors} selectedSymbol={selectedSymbol} onSelectSymbol={setSelectedSymbol} />
      </aside>

      <main>
        <div className="dashboard-header">
          <h2>{selectedSymbol ?? "Chọn 1 mã"}</h2>
          <div className="horizon-toggle">
            {HORIZONS.map((h) => (
              <button
                key={h.value}
                className={`horizon-toggle-btn${horizon === h.value ? " horizon-toggle-btn-active" : ""}`}
                onClick={() => setHorizon(h.value)}
              >
                {h.label}
              </button>
            ))}
          </div>
        </div>

        <CompanyInfo info={companyInfo} loading={companyLoading} />

        <WatchlistStrip
          symbols={sectorSymbols}
          selectedSymbol={selectedSymbol}
          horizon={horizon}
          onSelectSymbol={setSelectedSymbol}
        />

        <div className="panel" style={{ marginTop: "1rem" }}>
          <CandlestickChart ref={chartRef} initialBars={bars} />
        </div>
        <div className="panel" style={{ marginTop: "1rem" }}>
          <h3 className="section-title">Dự đoán AI</h3>
          {selectedSymbol && <AccuracyBadge symbol={selectedSymbol} horizon={horizon} />}
          <PredictionExplanation prediction={latestPrediction} />
        </div>

        <div style={{ marginTop: "1rem" }}>
          <OpportunitiesPanel horizon={horizon} onSelectSymbol={setSelectedSymbol} />
        </div>

        <div style={{ marginTop: "1rem" }}>
          <BacktestPanel horizon={horizon} />
        </div>

        <div style={{ marginTop: "1rem" }}>
          <LiveTradingSummary horizon={horizon} />
        </div>
      </main>

      <aside className="panel">
        <h3 className="section-title">Tin tức</h3>
        <NewsFeed news={news} />
      </aside>

      <ChatPanel selectedSymbol={selectedSymbol} />
    </div>
  );
}

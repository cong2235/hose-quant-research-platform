// Neu khong cau hinh VITE_API_BASE_URL luc build, dung cung origin voi trang
// (qua nginx reverse proxy /api) - tranh phai build lai frontend moi khi doi IP/domain.
const API_BASE_URL = import.meta.env.VITE_API_BASE_URL ?? "";

export interface Bar {
  time: string;
  open: number;
  high: number;
  low: number;
  close: number;
  volume: number;
}

export interface SectorInfo {
  sector: string;
  symbols: string[];
}

export interface NewsItem {
  id: number;
  title: string;
  url: string;
  source: string;
  published_at: string | null;
  sentiment_score: number | null;
  isMarketWide?: boolean;
}

export interface Explanation {
  top_features: { feature: string; contribution: number; value: number | null }[];
  sentences: string[];
  corp_action_note: string | null;
}

export interface PredictionItem {
  as_of_ts: string;
  target_ts: string;
  predicted_class: "up" | "flat" | "down";
  class_probs: Record<string, number>;
  predicted_return_p10: number;
  predicted_return_p50: number;
  predicted_return_p90: number;
  predicted_price_p10: number;
  predicted_price_p50: number;
  predicted_price_p90: number;
  explanation: Explanation | null;
}

export interface CompanyInfo {
  symbol: string;
  organ_name: string | null;
  profile: string | null;
  listing_date: string | null;
  chairman: string | null;
}

export interface LatestPrediction {
  symbol: string;
  as_of_ts: string;
  predicted_class: "up" | "flat" | "down";
  predicted_return_p50: number;
  last_close: number | null;
}

export interface PredictionAccuracy {
  total: number;
  correct: number;
  accuracy: number | null;
}

export interface ChatMessage {
  role: "user" | "assistant";
  content: string;
}

export interface Opportunity {
  symbol: string;
  as_of_ts: string;
  target_ts: string;
  predicted_class: "up" | "down";
  confidence: number;
  predicted_return_p10: number;
  predicted_return_p50: number;
  predicted_return_p90: number;
  predicted_price_p10: number;
  predicted_price_p50: number;
  predicted_price_p90: number;
}

export interface BacktestDay {
  date: string;
  trades: number;
  wins: number;
  losses: number;
  day_pnl: number;
  capital_after: number;
}

export interface BacktestResult {
  horizon: string;
  min_confidence: number;
  bet_amount: number;
  starting_capital: number;
  final_capital: number;
  total_trades: number;
  total_wins: number;
  total_losses: number;
  win_rate: number | null;
  total_pnl: number;
  return_pct: number | null;
  benchmark_return_pct?: number | null;
  daily: BacktestDay[];
  exit_reasons?: Record<string, number>;
}

export interface LivePosition {
  symbol: string;
  direction: "up" | "down";
  entry_ts: string;
  entry_price: number;
  entry_confidence: number;
  bet_amount: number;
}

export interface LiveSymbolStat {
  symbol: string;
  trades: number;
  wins: number;
  losses: number;
  win_rate: number | null;
  pnl: number;
}

// '3d' -> nen ngay, '15m' -> nen phut - phai khop model/features/horizons.py ben backend
export const HORIZON_INTERVAL: Record<string, string> = { "3d": "1d", "15m": "1m" };

async function getJson<T>(path: string): Promise<T> {
  const res = await fetch(`${API_BASE_URL}${path}`);
  if (!res.ok) {
    throw new Error(`GET ${path} failed: ${res.status}`);
  }
  return res.json() as Promise<T>;
}

export function fetchPrices(symbol: string, limit = 300, interval = "1d"): Promise<Bar[]> {
  return getJson(`/api/prices/${symbol}?limit=${limit}&interval=${interval}`);
}

export function fetchSectors(): Promise<SectorInfo[]> {
  return getJson("/api/sectors");
}

export function fetchNews(symbol?: string, limit = 30): Promise<NewsItem[]> {
  const q = symbol ? `?symbol=${symbol}&limit=${limit}` : `?limit=${limit}`;
  return getJson(`/api/news${q}`);
}

export function fetchPredictions(symbol: string, horizon = "3d", limit = 20): Promise<PredictionItem[]> {
  return getJson(`/api/predictions/${symbol}?horizon=${horizon}&limit=${limit}`);
}

export function fetchCompanyInfo(symbol: string): Promise<CompanyInfo> {
  return getJson(`/api/company/${symbol}`);
}

export function fetchLatestPredictions(symbols: string[], horizon = "3d"): Promise<LatestPrediction[]> {
  if (symbols.length === 0) return Promise.resolve([]);
  return getJson(`/api/predictions/latest?symbols=${symbols.join(",")}&horizon=${horizon}`);
}

export function fetchPredictionAccuracy(symbol: string, horizon = "3d", limit = 50): Promise<PredictionAccuracy> {
  return getJson(`/api/predictions/${symbol}/accuracy?horizon=${horizon}&limit=${limit}`);
}

export function fetchOpportunities(
  horizon = "15m",
  direction: "up" | "down" = "up",
  minConfidence = 0.6,
  limit = 20
): Promise<Opportunity[]> {
  return getJson(
    `/api/predictions/opportunities?horizon=${horizon}&direction=${direction}&min_confidence=${minConfidence}&limit=${limit}`
  );
}

export function runBacktest(
  horizon: string,
  minConfidence: number,
  startingCapital: number,
  betAmount: number
): Promise<BacktestResult> {
  return getJson(
    `/api/backtest/paper-trading?horizon=${horizon}&min_confidence=${minConfidence}` +
      `&starting_capital=${startingCapital}&bet_amount=${betAmount}`
  );
}

export function fetchLiveSummary(
  horizon = "15m",
  period: "day" | "week" = "day",
  startingCapital = 100_000_000
): Promise<BacktestResult> {
  return getJson(
    `/api/backtest/live-summary?horizon=${horizon}&period=${period}&starting_capital=${startingCapital}`
  );
}

export function fetchLivePositions(horizon = "15m"): Promise<LivePosition[]> {
  return getJson(`/api/backtest/live-positions?horizon=${horizon}`);
}

export function fetchLiveBySymbol(horizon = "15m"): Promise<LiveSymbolStat[]> {
  return getJson(`/api/backtest/live-by-symbol?horizon=${horizon}`);
}

export async function sendChatMessage(
  messages: ChatMessage[],
  symbol: string | null,
  mode: "general" | "trading" = "general",
): Promise<string> {
  const res = await fetch(`${API_BASE_URL}/api/chat`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ messages, symbol, mode }),
  });
  if (!res.ok) {
    throw new Error(`POST /api/chat failed: ${res.status}`);
  }
  const data = (await res.json()) as { reply: string };
  return data.reply;
}

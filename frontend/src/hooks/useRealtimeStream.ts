import { useEffect, useRef } from "react";
import type { Explanation } from "../api/client";

// Neu khong cau hinh VITE_WS_URL luc build, tu suy ra tu window.location (qua
// nginx reverse proxy /ws/stream) - tranh phai build lai frontend moi khi doi IP/domain.
function defaultWsUrl(): string {
  if (typeof window === "undefined") return "ws://localhost:8000/ws/stream";
  const protocol = window.location.protocol === "https:" ? "wss:" : "ws:";
  return `${protocol}//${window.location.host}/ws/stream`;
}

// || (khong phai ??) - Dockerfile luon set ENV VITE_WS_URL (rong neu build-arg
// khong truyen), Vite bake vao thanh "" (rong) chu khong phai undefined, ?? se
// KHONG fallback cho chuoi rong - da xac nhan thuc te gay WebSocket ket noi toi
// goc domain thay vi /ws/stream (xem ghi chu defaultWsUrl() ben tren).
const WS_URL = import.meta.env.VITE_WS_URL || defaultWsUrl();

export interface RealtimeBar {
  symbol: string;
  ts: string;
  open: number;
  high: number;
  low: number;
  close: number;
  volume: number;
  interval: string;
}

export interface RealtimePrediction {
  symbol: string;
  horizon: string;
  as_of_ts: string;
  target_ts: string;
  predicted_class: "up" | "flat" | "down";
  prob_up: number;
  prob_flat: number;
  prob_down: number;
  predicted_return_p10: number;
  predicted_return_p50: number;
  predicted_return_p90: number;
  predicted_price_p10: number;
  predicted_price_p50: number;
  predicted_price_p90: number;
  explanation: Explanation | null;
}

interface RawMessage {
  type: string;
  data: Record<string, string>;
}

function parseBar(data: Record<string, string>): RealtimeBar {
  return {
    symbol: data.symbol,
    ts: data.ts,
    open: Number(data.open),
    high: Number(data.high),
    low: Number(data.low),
    close: Number(data.close),
    volume: Number(data.volume),
    interval: data.interval,
  };
}

function parsePrediction(data: Record<string, string>): RealtimePrediction {
  let explanation: Explanation | null = null;
  try {
    explanation = data.explanation ? JSON.parse(data.explanation) : null;
  } catch {
    explanation = null;
  }
  return {
    symbol: data.symbol,
    horizon: data.horizon,
    as_of_ts: data.as_of_ts,
    target_ts: data.target_ts,
    predicted_class: data.predicted_class as "up" | "flat" | "down",
    prob_up: Number(data.prob_up),
    prob_flat: Number(data.prob_flat),
    prob_down: Number(data.prob_down),
    predicted_return_p10: Number(data.predicted_return_p10),
    predicted_return_p50: Number(data.predicted_return_p50),
    predicted_return_p90: Number(data.predicted_return_p90),
    predicted_price_p10: Number(data.predicted_price_p10),
    predicted_price_p50: Number(data.predicted_price_p50),
    predicted_price_p90: Number(data.predicted_price_p90),
    explanation,
  };
}

/** Ket noi 1 WebSocket duy nhat, tu dong reconnect neu mat ket noi (vd server restart). */
export function useRealtimeStream(
  onBar: (bar: RealtimeBar) => void,
  onPrediction?: (pred: RealtimePrediction) => void
) {
  const onBarRef = useRef(onBar);
  onBarRef.current = onBar;
  const onPredictionRef = useRef(onPrediction);
  onPredictionRef.current = onPrediction;

  useEffect(() => {
    let socket: WebSocket | null = null;
    let reconnectTimer: ReturnType<typeof setTimeout> | null = null;
    let closedByCleanup = false;

    function connect() {
      socket = new WebSocket(WS_URL);

      socket.onmessage = (event) => {
        try {
          const msg: RawMessage = JSON.parse(event.data);
          if (msg.type === "bar" || msg.type === "bar_live") {
            // "bar_live" = nen dang hinh thanh (chua chot, gia tri con doi) - dung
            // chung updateBar: lightweight-charts tu cap nhat tai cho neu time trung
            // voi nen cuoi, khong tao nen moi - cho hieu ung "nen chay muot" nhu san
            // giao dich that thay vi chi nhay 1 lan/phut.
            onBarRef.current(parseBar(msg.data));
          } else if (msg.type === "prediction") {
            onPredictionRef.current?.(parsePrediction(msg.data));
          }
        } catch {
          // bo qua message khong parse duoc, khong lam crash ket noi
        }
      };

      socket.onclose = () => {
        if (!closedByCleanup) {
          reconnectTimer = setTimeout(connect, 2000);
        }
      };
    }

    connect();

    return () => {
      closedByCleanup = true;
      if (reconnectTimer) clearTimeout(reconnectTimer);
      socket?.close();
    };
  }, []);
}

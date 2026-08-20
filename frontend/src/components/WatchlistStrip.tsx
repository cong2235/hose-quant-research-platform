import { useEffect, useState } from "react";
import { fetchLatestPredictions, type LatestPrediction } from "../api/client";

interface Props {
  symbols: string[];
  selectedSymbol: string | null;
  horizon: string;
  onSelectSymbol: (symbol: string) => void;
}

const ARROW: Record<string, string> = { up: "▲", down: "▼", flat: "▬" };
const ARROW_CLASS: Record<string, string> = { up: "watchlist-up", down: "watchlist-down", flat: "watchlist-flat" };

export function WatchlistStrip({ symbols, selectedSymbol, horizon, onSelectSymbol }: Props) {
  const [preds, setPreds] = useState<Record<string, LatestPrediction>>({});

  useEffect(() => {
    let cancelled = false;
    fetchLatestPredictions(symbols, horizon).then((data) => {
      if (cancelled) return;
      const bySymbol: Record<string, LatestPrediction> = {};
      for (const p of data) bySymbol[p.symbol] = p;
      setPreds(bySymbol);
    });
    return () => {
      cancelled = true;
    };
  }, [symbols, horizon]);

  if (symbols.length === 0) return null;

  return (
    <div className="watchlist-strip">
      {symbols.map((symbol) => {
        const p = preds[symbol];
        return (
          <button
            key={symbol}
            className={`watchlist-item${symbol === selectedSymbol ? " watchlist-item-active" : ""}`}
            onClick={() => onSelectSymbol(symbol)}
          >
            <span className="watchlist-symbol">{symbol}</span>
            <span className="watchlist-price">{p?.last_close != null ? p.last_close.toFixed(2) : "–"}</span>
            {p && (
              <span className={ARROW_CLASS[p.predicted_class]}>
                {ARROW[p.predicted_class]} {(p.predicted_return_p50 * 100).toFixed(1)}%
              </span>
            )}
          </button>
        );
      })}
    </div>
  );
}

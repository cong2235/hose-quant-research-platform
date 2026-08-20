import { useEffect, useState } from "react";
import { fetchPredictionAccuracy, type PredictionAccuracy } from "../api/client";

interface Props {
  symbol: string;
  horizon: string;
}

export function AccuracyBadge({ symbol, horizon }: Props) {
  const [acc, setAcc] = useState<PredictionAccuracy | null>(null);

  useEffect(() => {
    let cancelled = false;
    setAcc(null);
    fetchPredictionAccuracy(symbol, horizon).then((data) => {
      if (!cancelled) setAcc(data);
    });
    return () => {
      cancelled = true;
    };
  }, [symbol, horizon]);

  if (!acc || acc.total === 0 || acc.accuracy === null) {
    return <div className="accuracy-badge accuracy-badge-empty">Chưa đủ dữ liệu để đánh giá độ chính xác.</div>;
  }

  const pct = (acc.accuracy * 100).toFixed(0);
  return (
    <div className="accuracy-badge">
      Độ chính xác gần đây: <strong>{pct}%</strong> ({acc.correct}/{acc.total} lần đúng hướng)
    </div>
  );
}

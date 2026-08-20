import { useEffect, useState } from "react";
import { fetchOpportunities, type Opportunity } from "../api/client";

interface Props {
  horizon: string;
  onSelectSymbol: (symbol: string) => void;
}

const CONFIDENCE_OPTIONS = [
  { value: 0.6, label: "≥60% (chính xác thực đo ~71%)" },
  { value: 0.8, label: "≥80% (chính xác thực đo ~89%, hiếm khi xảy ra)" },
  { value: 0.4, label: "≥40% (gần ngẫu nhiên, chỉ để tham khảo)" },
];

export function OpportunitiesPanel({ horizon, onSelectSymbol }: Props) {
  const [direction, setDirection] = useState<"up" | "down">("up");
  const [minConfidence, setMinConfidence] = useState(0.6);
  const [items, setItems] = useState<Opportunity[] | null>(null);

  useEffect(() => {
    let cancelled = false;
    setItems(null);
    fetchOpportunities(horizon, direction, minConfidence, 20).then((data) => {
      if (!cancelled) setItems(data);
    });
    return () => {
      cancelled = true;
    };
  }, [horizon, direction, minConfidence]);

  return (
    <div className="panel">
      <h3 className="section-title">Cơ hội giao dịch (xếp theo độ tin cậy)</h3>
      <div className="disclaimer" style={{ marginBottom: "0.6rem" }}>
        Hỗ trợ quyết định — không phải lệnh mua/bán chắc chắn. "An toàn" là kịch bản p10 (10% khả năng còn tệ hơn
        mức này), "Kỳ vọng" là p50, "Lạc quan" là p90.
      </div>

      <div className="opportunities-controls">
        <div className="horizon-toggle">
          <button
            className={`horizon-toggle-btn${direction === "up" ? " horizon-toggle-btn-active" : ""}`}
            onClick={() => setDirection("up")}
          >
            Tăng
          </button>
          <button
            className={`horizon-toggle-btn${direction === "down" ? " horizon-toggle-btn-active" : ""}`}
            onClick={() => setDirection("down")}
          >
            Giảm
          </button>
        </div>
        <select
          className="opportunities-confidence-select"
          value={minConfidence}
          onChange={(e) => setMinConfidence(Number(e.target.value))}
        >
          {CONFIDENCE_OPTIONS.map((opt) => (
            <option key={opt.value} value={opt.value}>
              {opt.label}
            </option>
          ))}
        </select>
      </div>

      {items === null && <div className="muted-note">Đang tải…</div>}
      {items !== null && items.length === 0 && (
        <div className="muted-note">Không có mã nào đạt ngưỡng tin cậy này lúc này.</div>
      )}
      {items !== null && items.length > 0 && (
        <table className="opportunities-table">
          <thead>
            <tr>
              <th>Mã</th>
              <th>Tin cậy</th>
              <th>An toàn (p10)</th>
              <th>Kỳ vọng (p50)</th>
              <th>Lạc quan (p90)</th>
            </tr>
          </thead>
          <tbody>
            {items.map((o) => (
              <tr key={o.symbol} className="opportunities-row" onClick={() => onSelectSymbol(o.symbol)}>
                <td className="opportunities-symbol">{o.symbol}</td>
                <td>{(o.confidence * 100).toFixed(0)}%</td>
                <td className={o.predicted_return_p10 >= 0 ? "watchlist-up" : "watchlist-down"}>
                  {(o.predicted_return_p10 * 100).toFixed(1)}%
                </td>
                <td className={o.predicted_return_p50 >= 0 ? "watchlist-up" : "watchlist-down"}>
                  {(o.predicted_return_p50 * 100).toFixed(1)}%
                </td>
                <td className={o.predicted_return_p90 >= 0 ? "watchlist-up" : "watchlist-down"}>
                  {(o.predicted_return_p90 * 100).toFixed(1)}%
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </div>
  );
}

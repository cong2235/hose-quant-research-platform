import type { PredictionItem } from "../api/client";

interface Props {
  prediction: PredictionItem | null;
}

const CLASS_LABEL: Record<string, string> = { up: "TĂNG", flat: "ĐI NGANG", down: "GIẢM" };
const CLASS_COLOR: Record<string, string> = { up: "#26a69a", flat: "#888", down: "#ef5350" };

export function PredictionExplanation({ prediction }: Props) {
  if (!prediction) {
    return <div className="muted-note">Chưa có dự đoán cho mã này.</div>;
  }

  const { predicted_class, predicted_return_p10, predicted_return_p50, predicted_return_p90, explanation } = prediction;

  return (
    <div style={{ display: "flex", flexDirection: "column", gap: "0.6rem" }}>
      <div style={{ display: "flex", alignItems: "center", gap: "0.75rem" }}>
        <span className="prediction-badge" style={{ background: CLASS_COLOR[predicted_class] }}>
          {CLASS_LABEL[predicted_class] ?? predicted_class}
        </span>
        <span style={{ fontSize: "0.9rem" }}>
          Kỳ vọng {(predicted_return_p50 * 100).toFixed(1)}% (khoảng {(predicted_return_p10 * 100).toFixed(1)}% đến{" "}
          {(predicted_return_p90 * 100).toFixed(1)}%)
        </span>
      </div>

      {explanation?.corp_action_note && <div className="corp-action-note">{explanation.corp_action_note}</div>}

      {explanation && explanation.sentences && explanation.sentences.length > 0 && (
        <ul className="prediction-explanation-list">
          {explanation.sentences.map((s, i) => (
            <li key={i}>{s}</li>
          ))}
        </ul>
      )}

      <div className="disclaimer">
        Dự đoán mang tính tham khảo, không phải khuyến nghị đầu tư. Độ chính xác thực tế còn hạn chế.
      </div>
    </div>
  );
}

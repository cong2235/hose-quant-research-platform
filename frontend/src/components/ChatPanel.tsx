import { Fragment, useRef, useState } from "react";
import { sendChatMessage, type ChatMessage } from "../api/client";

interface Props {
  selectedSymbol: string | null;
}

type ChatMode = "general" | "trading";

// Render markdown-lite (bold, bang, gach dau dong) tu tra loi LLM - khong dung
// thu vien ngoai (react-markdown), chi xu ly dung tap cu phap model hay dung
// (**dam**, bang | a | b |, gach dau dong -/*) de giu bundle nho.
function renderInline(text: string, keyPrefix: string): React.ReactNode {
  const parts = text.split(/(\*\*[^*]+\*\*)/g).filter((p) => p !== "");
  return parts.map((part, i) =>
    part.startsWith("**") && part.endsWith("**") && part.length > 4 ? (
      <strong key={`${keyPrefix}-${i}`}>{part.slice(2, -2)}</strong>
    ) : (
      <Fragment key={`${keyPrefix}-${i}`}>{part}</Fragment>
    ),
  );
}

function renderTable(lines: string[], key: string): React.ReactNode {
  const rows = lines.map((l) => {
    const trimmed = l.trim();
    const body = trimmed.replace(/^\|/, "").replace(/\|$/, "");
    return body.split("|").map((c) => c.trim());
  });
  if (rows.length < 2) return null;
  const [header, separator, ...rest] = rows;
  const isSeparatorRow = separator.every((c) => /^:?-+:?$/.test(c));
  const bodyRows = isSeparatorRow ? rest : rows.slice(1);
  return (
    <table className="chat-table" key={key}>
      <thead>
        <tr>
          {header.map((c, i) => (
            <th key={i}>{renderInline(c, `${key}-h${i}`)}</th>
          ))}
        </tr>
      </thead>
      <tbody>
        {bodyRows.map((r, ri) => (
          <tr key={ri}>
            {r.map((c, ci) => (
              <td key={ci}>{renderInline(c, `${key}-${ri}-${ci}`)}</td>
            ))}
          </tr>
        ))}
      </tbody>
    </table>
  );
}

function ChatBubbleContent({ text }: { text: string }) {
  const blocks = text.split(/\n{2,}/);
  return (
    <>
      {blocks.map((block, bi) => {
        const lines = block.split("\n").filter((l) => l.trim());
        if (lines.length === 0) return null;

        if (lines.length >= 2 && lines.every((l) => l.trim().startsWith("|"))) {
          return renderTable(lines, `t${bi}`);
        }

        if (lines.every((l) => /^[-*]\s+/.test(l.trim()))) {
          return (
            <ul className="chat-list" key={`l${bi}`}>
              {lines.map((l, li) => (
                <li key={li}>{renderInline(l.trim().replace(/^[-*]\s+/, ""), `l${bi}-${li}`)}</li>
              ))}
            </ul>
          );
        }

        return (
          <p className="chat-paragraph" key={`p${bi}`}>
            {lines.map((l, li) => (
              <Fragment key={li}>
                {renderInline(l, `p${bi}-${li}`)}
                {li < lines.length - 1 && <br />}
              </Fragment>
            ))}
          </p>
        );
      })}
    </>
  );
}

export function ChatPanel({ selectedSymbol }: Props) {
  const [open, setOpen] = useState(false);
  const [mode, setMode] = useState<ChatMode>("general");
  const [messages, setMessages] = useState<ChatMessage[]>([]);
  const [input, setInput] = useState("");
  const [sending, setSending] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const listRef = useRef<HTMLDivElement>(null);

  const scrollToBottom = () => {
    requestAnimationFrame(() => {
      listRef.current?.scrollTo({ top: listRef.current.scrollHeight });
    });
  };

  const handleSend = () => {
    const text = input.trim();
    if (!text || sending) return;

    const next = [...messages, { role: "user", content: text } as ChatMessage];
    setMessages(next);
    setInput("");
    setSending(true);
    setError(null);
    scrollToBottom();

    sendChatMessage(next, selectedSymbol, mode)
      .then((reply) => {
        setMessages([...next, { role: "assistant", content: reply }]);
        scrollToBottom();
      })
      .catch(() => {
        setError("Không gửi được tin nhắn, thử lại sau.");
      })
      .finally(() => setSending(false));
  };

  const handleKeyDown = (e: React.KeyboardEvent<HTMLTextAreaElement>) => {
    if (e.key === "Enter" && !e.shiftKey) {
      e.preventDefault();
      handleSend();
    }
  };

  return (
    <div className="chat-root">
      {open && (
        <div className="chat-panel panel">
          <div className="chat-header">
            <h3 className="section-title" style={{ margin: 0 }}>
              {mode === "trading" ? "Chuyên gia trading ngắn hạn" : "Chuyên gia tài chính"}
            </h3>
            <div className="chat-mode-toggle">
              <button
                className={`chat-mode-btn ${mode === "general" ? "chat-mode-btn-active" : ""}`}
                onClick={() => setMode("general")}
              >
                Chung
              </button>
              <button
                className={`chat-mode-btn ${mode === "trading" ? "chat-mode-btn-active" : ""}`}
                onClick={() => setMode("trading")}
              >
                Trading
              </button>
            </div>
            <button className="chat-close-btn" onClick={() => setOpen(false)} aria-label="Đóng chat">
              ×
            </button>
          </div>
          <div className="chat-disclaimer">
            {mode === "trading"
              ? "Hỗ trợ canh thời điểm mua/bán dựa trên tín hiệu nội bộ — không phải lệnh chắc chắn. Tín hiệu 15 phút chỉ mang tính mô phỏng, không thực thi được thật trong tài khoản cơ sở thông thường ở VN (chưa qua T+2)."
              : "Hỗ trợ quyết định dựa trên dữ liệu nội bộ (dự đoán, giá, tin tức đã lưu) — không phải khuyến nghị đầu tư chắc chắn."}
          </div>
          <div className="chat-messages" ref={listRef}>
            {messages.length === 0 && (
              <div className="muted-note">
                {mode === "trading"
                  ? `Hỏi về mã ${selectedSymbol ?? "đang chọn"}: có nên vào lệnh không, khi nào nên cắt lỗ/chốt lời — hoặc hỏi "có mã nào đang có tín hiệu tốt" để xem cơ hội hiện tại.`
                  : `Hỏi về mã ${selectedSymbol ?? "đang chọn"}: dự đoán, độ chính xác gần đây, tin tức, hoặc nên cân nhắc gì trước khi mua/bán.`}
              </div>
            )}
            {messages.map((m, i) => (
              <div key={i} className={`chat-bubble chat-bubble-${m.role}`}>
                <ChatBubbleContent text={m.content} />
              </div>
            ))}
            {sending && <div className="chat-bubble chat-bubble-assistant chat-bubble-pending">Đang trả lời…</div>}
          </div>
          {error && <div className="chat-error">{error}</div>}
          <div className="chat-input-row">
            <textarea
              className="chat-input"
              value={input}
              onChange={(e) => setInput(e.target.value)}
              onKeyDown={handleKeyDown}
              placeholder="Nhập câu hỏi..."
              rows={1}
            />
            <button className="chat-send-btn" onClick={handleSend} disabled={sending || !input.trim()}>
              Gửi
            </button>
          </div>
        </div>
      )}
      <button className="chat-fab" onClick={() => setOpen((v) => !v)} aria-label="Mở chat chuyên gia tài chính">
        {open ? "×" : "💬"}
      </button>
    </div>
  );
}

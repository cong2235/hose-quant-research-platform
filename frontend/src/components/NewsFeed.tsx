import type { NewsItem } from "../api/client";

interface Props {
  news: NewsItem[];
}

function sentimentColor(score: number | null): string {
  if (score === null) return "#888";
  if (score > 0) return "#26a69a";
  if (score < 0) return "#ef5350";
  return "#888";
}

export function NewsFeed({ news }: Props) {
  if (news.length === 0) {
    return <div className="muted-note">Chưa có tin tức.</div>;
  }

  return (
    <div className="news-list">
      {news[0]?.isMarketWide && (
        <div className="news-market-wide-note">Chưa có tin riêng cho mã này — hiển thị tin thị trường chung</div>
      )}
      {news.map((item) => (
        <a key={item.id} href={item.url} target="_blank" rel="noreferrer" className="news-item">
          <div className="news-item-body" style={{ borderLeftColor: sentimentColor(item.sentiment_score) }}>
            <div className="news-title">{item.title}</div>
            <div className="news-meta">
              {item.source} · {item.published_at ? new Date(item.published_at).toLocaleString("vi-VN") : ""}
            </div>
          </div>
        </a>
      ))}
    </div>
  );
}

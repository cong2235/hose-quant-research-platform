import type { CompanyInfo as CompanyInfoType } from "../api/client";

interface Props {
  info: CompanyInfoType | null;
  loading: boolean;
}

export function CompanyInfo({ info, loading }: Props) {
  if (loading) {
    return <div className="muted-note">Đang tải thông tin công ty...</div>;
  }
  if (!info) {
    return <div className="muted-note">Chưa có thông tin công ty.</div>;
  }

  return (
    <div style={{ display: "flex", flexDirection: "column", gap: "0.4rem", marginBottom: "0.5rem" }}>
      {info.organ_name && <div className="company-name">{info.organ_name}</div>}
      <div className="company-meta">
        {info.listing_date && <span>Niêm yết: {new Date(info.listing_date).toLocaleDateString("vi-VN")}</span>}
        {info.chairman && <span>Chủ tịch HĐQT: {info.chairman}</span>}
      </div>
      {info.profile && <p className="company-profile">{info.profile}</p>}
    </div>
  );
}

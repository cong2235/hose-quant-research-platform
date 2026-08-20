"""E2 (Phase E, roadmap D-F): nang cap sentiment tu tu dien tu khoa (ingestion/news/
sentiment.py) len 1 classifier nhe hoc tu nhan do LLM gan - khong dung PhoBERT/embedding
(qua nang so voi quy mo hien tai, da xac nhan trong plan). Chay THU CONG/dinh ky (khong
phai job lien tuc trong scheduler), vi du:
    docker compose run --rm model python -m training.sentiment_labeling

LUU Y ve nguon LLM: ANTHROPIC_API_KEY (backend chat) va Bedrock deu khong dung duoc luc
trien khai (tai khoan AWS chua duoc cap quyen Bedrock, khong co key Anthropic rieng) -
dung tam 1 router API tuong thich OpenAI (bien env LLM_ROUTER_*) nguoi dung da co san,
model mien phi ("combo") KHONG dam bao la Claude (co the la DeepSeek/model khac tuy lan
goi, da xac nhan thuc te luc test) - van du dung cho tac vu gan nhan don gian nay. De
doi lai nguon that (vd Anthropic that/Bedrock sau khi duoc cap quyen), chi can sua
_call_llm() ben duoi, phan con lai cua script khong doi.

29/07 - nang cap them "muc do anh huong" (severity 1-5), khong chi huong tich cuc/tieu
cuc: phan tich feature importance cua model 3d dang chay cho thay news_sentiment_mean_3d
importance = 0 (chua tung duoc dung) VA ngay ca khi co du lieu, 1 diem so [-1,1] thuan
huong khong phan biet duoc "tin nho khong dang ke" voi "tin nghiem trong" - theo dung
gop y nguoi dung: 1 tin xau CO THE anh huong lon toi gia, nen can danh gia CA muc do,
khong chi chieu. score(text) cuoi cung = huong * (severity/5) - tin cang nghiem trong
cang duoc khuech dai, tin vun vat bi giam nhe du huong ro rang.

2 buoc:
1. Gan nhan (label + severity) cho cac dong `news` CHUA co sentiment_label, bang LLM
   qua router (batch nhieu bai/lan goi de tiet kiem - xem _LABEL_BATCH_SIZE).
2. Train tren TOAN BO dong da co nhan (ca nhan cu tu lan chay truoc): 1 TfidfVectorizer
   dung chung + 1 LogisticRegression (huong) + 1 Ridge (severity, hoi quy vi la thang do
   thu tu 1-5 khong phai lop roi rac). Luu ca 3 vao 1 dict qua joblib - duong dan doc tu
   SENTIMENT_MODEL_PATH (cung quy uoc voi MODEL_REGISTRY_PATH cua model gia).

sentiment.py::score() se tu dong load file nay neu ton tai (xem sua doi o do) - khong
can doi caller o crawler.py."""

import asyncio
import json
import logging
import os
import re

import httpx
import joblib
import psycopg
from sklearn.linear_model import LogisticRegression, Ridge
from sklearn.feature_extraction.text import TfidfVectorizer

from news.sentiment import strip_accents

log = logging.getLogger(__name__)

_LABEL_BATCH_SIZE = 20
_VALID_LABELS = {"positive", "negative", "neutral"}
_JSON_FENCE_RE = re.compile(r"```(?:json)?\s*(.*?)\s*```", re.DOTALL)

_LABEL_SYSTEM_PROMPT = """Ban la chuyen gia phan tich tin tuc tai chinh chung khoan Viet Nam.
Voi moi bai trong danh sach duoc danh so, danh gia 2 dieu tren goc do tac dong den gia co
phieu cua doanh nghiep lien quan:

1. "label" - huong tac dong:
- "positive": tin tot cho gia co phieu (loi nhuan tang, vuot ke hoach, hop dong lon, ...)
- "negative": tin xau cho gia co phieu (thua lo, canh bao, dieu tra, no xau, ...)
- "neutral": trung tinh/khong ro tac dong (bao cao tai chinh dinh ky khong noi bat, tin hanh chinh...)

2. "severity" - MUC DO anh huong toi gia, so nguyen 1-5:
- 1: khong dang ke (tin hanh chinh thong thuong, bao cao dinh ky khong co gi bat ngo)
- 2: nho (thay doi nhan su cap trung, tin dia phuong)
- 3: vua (ket qua kinh doanh lech nhe so ky vong, hop dong tam trung)
- 4: lon (loi nhuan/thua lo vuot xa ky vong, hop dong/du an lon, thay doi lanh dao cap cao)
- 5: rat nghiem trong (dieu tra hinh su, no xau lon, phá san, be boi, mat hop dong chien luoc)

CHI tra ve 1 mang JSON, khong giai thich gi them, dung dinh dang:
[{"id": <id so nguyen>, "label": "positive|negative|neutral", "severity": <so nguyen 1-5>}, ...]"""


def _fetch_unlabeled(conn: psycopg.Connection) -> list[tuple[int, str, str]]:
    with conn.cursor() as cur:
        cur.execute("SELECT id, title, body FROM news WHERE sentiment_label IS NULL ORDER BY id")
        return cur.fetchall()


def _save_labels(conn: psycopg.Connection, labels: dict[int, tuple[str, int]]) -> None:
    with conn.cursor() as cur:
        for news_id, (label, severity) in labels.items():
            cur.execute(
                "UPDATE news SET sentiment_label = %s, severity = %s WHERE id = %s",
                (label, severity, news_id),
            )
    conn.commit()


async def _call_llm(client: httpx.AsyncClient, user_content: str) -> str:
    """OpenAI-compatible /chat/completions - doi lai ham nay neu sau nay doi nguon LLM
    (vd Anthropic that/Bedrock) ma khong can sua phan con lai cua script."""
    resp = await client.post(
        "/chat/completions",
        json={
            "model": os.environ["LLM_ROUTER_MODEL"],
            "max_tokens": 4096,
            "messages": [
                {"role": "system", "content": _LABEL_SYSTEM_PROMPT},
                {"role": "user", "content": user_content},
            ],
        },
    )
    resp.raise_for_status()
    # router tra ve JSON kem rac phia sau (vd "data: [DONE]" kieu SSE lan vao response
    # thuong, da xac nhan thuc te) - resp.json() se loi "Extra data". raw_decode() chi
    # parse 1 gia tri JSON dau tien, bo qua phan thua phia sau.
    payload, _ = json.JSONDecoder().raw_decode(resp.text)
    return payload["choices"][0]["message"]["content"]


def _extract_json_array(text: str) -> list:
    # Model mien phi (khong phai Claude) khong luon tuan thu "chi tra ve JSON" nghiem
    # ngat nhu da yeu cau trong prompt - thuc te co the boc JSON trong ```json ... ```
    # hoac them text truoc/sau. Thu boc fence truoc, roi tim doan [...] dau tien.
    fence_match = _JSON_FENCE_RE.search(text)
    candidate = fence_match.group(1) if fence_match else text
    start, end = candidate.find("["), candidate.rfind("]")
    if start == -1 or end == -1:
        raise json.JSONDecodeError("khong tim thay mang JSON", candidate, 0)
    return json.loads(candidate[start : end + 1])


async def _label_batch(client: httpx.AsyncClient, rows: list[tuple[int, str, str]]) -> dict[int, tuple[str, int]]:
    items = "\n".join(f"{i}. [id={news_id}] {title} - {body or ''}" for i, (news_id, title, body) in enumerate(rows, 1))
    text = await _call_llm(client, items)
    try:
        parsed = _extract_json_array(text)
    except json.JSONDecodeError:
        log.exception("khong parse duoc JSON tra ve, bo qua batch nay: %s", text[:500])
        return {}

    labels: dict[int, tuple[str, int]] = {}
    for entry in parsed:
        news_id, label, severity = entry.get("id"), entry.get("label"), entry.get("severity")
        if not (isinstance(news_id, int) and label in _VALID_LABELS):
            continue
        # LLM mien phi co the tra severity dang string/thieu/ngoai khoang - ep kieu +
        # kep an toan ve [1,5] thay vi bo qua ca dong (van con nhan huong dung).
        try:
            severity = max(1, min(5, int(severity)))
        except (TypeError, ValueError):
            severity = 3
        labels[news_id] = (label, severity)
    return labels


async def _label_batch_with_retry(
    client: httpx.AsyncClient, rows: list[tuple[int, str, str]], min_size: int = 2
) -> dict[int, tuple[str, int]]:
    """Boc _label_batch: neu router tra rong (da xac nhan thuc te - co ve tu choi/loc
    noi dung khi ca batch chua nhieu tu khoa nhay cam nhu "bi bat"/"giai chap" cung
    luc), CHIA DOI batch va thu lai de^ ma^i luc thay vi bo qua ca batch - chi anh huong
    toi dung batch bi loi, khong lam cham cac batch dang chay tot o kich thuoc mac dinh.
    Dung o min_size (mac dinh 2, khong chia xuong 1 vi 1 tin le co the van bi loc, dung
    lai de tranh de qui vo han/qua nhieu request)."""
    try:
        labels = await _label_batch(client, rows)
    except Exception:
        log.exception("loi goi LLM cho %d dong, bo qua", len(rows))
        return {}

    if labels or len(rows) <= min_size:
        return labels

    log.warning("batch %d dong tra rong (co the bi loc noi dung) - chia doi thu lai", len(rows))
    mid = len(rows) // 2
    left = await _label_batch_with_retry(client, rows[:mid], min_size)
    right = await _label_batch_with_retry(client, rows[mid:], min_size)
    return {**left, **right}


async def label_unlabeled_news(dsn: str) -> int:
    async with httpx.AsyncClient(
        base_url=os.environ["LLM_ROUTER_BASE_URL"],
        headers={"Authorization": f"Bearer {os.environ['LLM_ROUTER_API_KEY']}"},
        timeout=60.0,
    ) as client:
        with psycopg.connect(dsn) as conn:
            rows = _fetch_unlabeled(conn)
            log.info("co %d bai chua gan nhan", len(rows))
            total_labeled = 0
            for i in range(0, len(rows), _LABEL_BATCH_SIZE):
                batch = rows[i : i + _LABEL_BATCH_SIZE]
                labels = await _label_batch_with_retry(client, batch)
                if labels:
                    _save_labels(conn, labels)
                    total_labeled += len(labels)
                log.info("da gan nhan %d/%d bai (batch %d-%d)", total_labeled, len(rows), i, i + len(batch))
            return total_labeled


def train_classifier(dsn: str, model_path: str) -> int:
    with psycopg.connect(dsn) as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT title, body, sentiment_label, severity FROM news WHERE sentiment_label IS NOT NULL"
        )
        rows = cur.fetchall()

    if len(rows) < 30:
        log.warning(
            "chi co %d dong da gan nhan (< 30) - qua it de train co y nghia, bo qua "
            "train lan nay (chay lai script sau khi co them du lieu). sentiment.py se "
            "tiep tuc dung tu dien tu khoa lam fallback.", len(rows),
        )
        return 0

    texts = [strip_accents(f"{title} {body or ''}") for title, body, _, _ in rows]
    labels = [label for _, _, label, _ in rows]
    # severity co the NULL cho cac dong gan nhan TRUOC khi them cot nay - mac dinh 3
    # (trung binh) thay vi loai bo dong, van dung duoc cho phan huong.
    severities = [float(sev) if sev is not None else 3.0 for _, _, _, sev in rows]

    # Chot an toan: model mien phi qua router KHONG on dinh giua cac lan goi (co the
    # doi model nen tang tuy luc - da xac nhan thuc te), co the tra ve 1 batch gan nhan
    # LECH HOAN TOAN (vd 0 tin "negative") - neu train binh thuong, LogisticRegression
    # se mat han 1 lop trong classes_, khien du doan SAI HUONG nghiem trong (vd tin
    # tieu cuc ro rang lai ra diem duong) ma KHONG bao loi gi ca - da gap thuc te. Bo
    # qua train (giu nguyen file model CU, KHONG ghi de bang model hong) neu bat ky lop
    # nao trong 3 lop co qua it mau.
    _MIN_PER_CLASS = 3
    label_counts = {c: labels.count(c) for c in _VALID_LABELS}
    if any(label_counts[c] < _MIN_PER_CLASS for c in _VALID_LABELS):
        log.warning(
            "phan bo nhan qua lech (%s) - it nhat 1 lop < %d mau, BO QUA train lan nay "
            "de tranh ghi de model dang co bang 1 ban thieu han 1 huong. Chay lai script "
            "sau (co the router se gan nhan can bang hon lan khac).",
            label_counts, _MIN_PER_CLASS,
        )
        return 0

    vectorizer = TfidfVectorizer(max_features=5000, ngram_range=(1, 2))
    X = vectorizer.fit_transform(texts)

    clf = LogisticRegression(max_iter=1000, class_weight="balanced")
    clf.fit(X, labels)

    # Hoi quy (khong phai phan loai) cho severity vi day la thang do THU TU (1-5), gan
    # nhau co y nghia gan nhau - Ridge don gian, du dung voi tap nho hien tai.
    severity_model = Ridge(alpha=1.0)
    severity_model.fit(X, severities)

    bundle = {"vectorizer": vectorizer, "clf": clf, "severity_model": severity_model}
    os.makedirs(os.path.dirname(model_path), exist_ok=True)
    joblib.dump(bundle, model_path)
    log.info("da train + luu classifier+severity (%d dong) vao %s", len(rows), model_path)
    return len(rows)


async def main() -> None:
    dsn = os.environ["DATABASE_URL"]
    model_path = os.environ.get("SENTIMENT_MODEL_PATH", "model/registry/sentiment/sentiment_clf.joblib")

    n_labeled = await label_unlabeled_news(dsn)
    log.info("gan nhan xong %d bai moi", n_labeled)
    train_classifier(dsn, model_path)


if __name__ == "__main__":
    from dotenv import load_dotenv

    load_dotenv()
    logging.basicConfig(level=logging.INFO)
    asyncio.run(main())

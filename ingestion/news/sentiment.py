"""Sentiment tho so bang tu dien tu khoa tai chinh VN - nhanh, tat dinh, du dung
lam baseline. De ho de sau nay thay bang model PhoBERT ma khong doi caller
(chi can giu nguyen chu ky ham `score(text) -> float trong [-1, 1]`).

Phase E2: neu co file classifier da train (model/training/sentiment_labeling.py, hoc
tu nhan do LLM gan) tai SENTIMENT_MODEL_PATH, dung no thay cho tu dien tu khoa - load
1 lan luc import, KHONG loi neu file/dependency thieu (fallback ve tu dien, dung y nhu
docstring goc da du tinh: doi model ma khong doi caller)."""

import logging
import os
import re

log = logging.getLogger(__name__)

_classifier = None
_classifier_load_attempted = False


def _get_classifier():
    global _classifier, _classifier_load_attempted
    if _classifier_load_attempted:
        return _classifier
    _classifier_load_attempted = True
    model_path = os.environ.get("SENTIMENT_MODEL_PATH", "model/registry/sentiment/sentiment_clf.joblib")
    if not os.path.exists(model_path):
        return None
    try:
        import joblib

        _classifier = joblib.load(model_path)
        log.info("da load sentiment classifier tu %s", model_path)
    except Exception:
        log.exception("loi load sentiment classifier tu %s, dung fallback tu dien tu khoa", model_path)
        _classifier = None
    return _classifier


_POSITIVE = [
    "tang", "tang truong", "lai", "loi nhuan tang", "but pha", "khoi sac",
    "ky luc", "vuot", "tich cuc", "hoi phuc", "tang manh", "danh gia cao",
    "trien vong", "mua rong", "dot bien",
]
_NEGATIVE = [
    "giam", "lo", "thua lo", "ban thao", "lao doc", "tieu cuc", "rui ro",
    "canh bao", "sut giam", "giam manh", "ban rong", "khung hoang", "phá san",
    "no xau", "dieu tra", "khoi to",
]


def strip_accents(s: str) -> str:
    # so khop tho: bo dau de khop ca ban co dau/khong dau cua tu dien tren
    import unicodedata

    return "".join(
        c for c in unicodedata.normalize("NFD", s) if unicodedata.category(c) != "Mn"
    ).lower()


def score(text: str) -> float:
    """Tra ve diem trong [-1, 1]: >0 tich cuc, <0 tieu cuc, 0 trung tinh/khong ro.

    Neu co model da train (xem _get_classifier - tu 29/07 la 1 dict {vectorizer, clf,
    severity_model}, khong con la 1 sklearn Pipeline don), diem = huong * (severity/5):
    - huong = P(positive) - P(negative) tu clf.predict_proba (giong truoc).
    - severity = severity_model.predict, so 1-5 the hien MUC DO anh huong (khong chi
      chieu) - theo gop y: 1 tin xau nghiem trong (severity cao) can duoc khuech dai
      manh hon 1 tin xau vun vat (severity thap), khong the coi ca 2 nhu nhau chi vi
      cung la "negative". Kep ve [1,5] neu model tra ngoai khoang.
    Loi khi du doan (vd file model hong/dinh dang cu) -> fallback ve tu dien tu khoa,
    khong lam crawl that bai."""
    bundle = _get_classifier()
    if bundle is not None:
        try:
            normalized_text = strip_accents(text)
            X = bundle["vectorizer"].transform([normalized_text])
            proba = bundle["clf"].predict_proba(X)[0]
            classes = list(bundle["clf"].classes_)
            pos = proba[classes.index("positive")] if "positive" in classes else 0.0
            neg = proba[classes.index("negative")] if "negative" in classes else 0.0
            direction = float(pos - neg)

            severity = float(bundle["severity_model"].predict(X)[0])
            severity = max(1.0, min(5.0, severity))
            return direction * (severity / 5.0)
        except Exception:
            log.exception("loi du doan bang sentiment classifier, dung fallback tu dien tu khoa")

    normalized = strip_accents(text)
    pos_count = sum(len(re.findall(rf"\b{re.escape(w)}\b", normalized)) for w in _POSITIVE)
    neg_count = sum(len(re.findall(rf"\b{re.escape(w)}\b", normalized)) for w in _NEGATIVE)
    total = pos_count + neg_count
    if total == 0:
        return 0.0
    return (pos_count - neg_count) / total

"""Làm sạch text review trước khi đưa vào model, và tìm lại evidence nguyên văn trong text gốc.

Nguyên tắc:
- Chỉ chuẩn hóa hình thức: Unicode NFC, bỏ ký tự điều khiển/ký tự vô hình, gộp khoảng trắng.
- KHÔNG sửa teencode, chính tả hay diễn giải lại nội dung review.
- Text gốc (raw) luôn được giữ nguyên; evidence trả ra là một lát cắt của raw, không phải của text đã làm sạch.
"""
# src/preprocess.py
import re
import unicodedata
from dataclasses import dataclass

DEFAULT_MAX_CHARS = 1500
_INVISIBLE = frozenset({"​", "‌", "‍", "⁠", "﻿", "­"})
# Dấu bao quanh mà model hay tự thêm vào evidence
_EVIDENCE_WRAPPERS = " \t\n\r\"'`“”‘’«»"

_NEWLINE_RUN = re.compile(r"[ ]*\n\s*")
_SPACE_RUN = re.compile(r" {2,}")


def _is_dropped(ch: str) -> bool:
    """Ký tự bị bỏ hẳn: vô hình hoặc ký tự điều khiển (trừ khoảng trắng, xử lý riêng)."""
    return ch in _INVISIBLE or (not ch.isspace() and unicodedata.category(ch) in ("Cc", "Cf"))


def clean_text(raw: str) -> str:
    out: list[str] = []
    for ch in unicodedata.normalize("NFC", raw):
        if _is_dropped(ch):
            continue
        if ch.isspace():
            out.append("\n" if ch == "\n" else " ")
        else:
            out.append(ch)
    text = _NEWLINE_RUN.sub("\n", "".join(out))
    return _SPACE_RUN.sub(" ", text).strip()


@dataclass(frozen=True)
class PreparedText:
    raw: str
    text: str
    truncated: bool
    cleaned_length: int
    
def prepare_text(raw: str, max_chars: int = DEFAULT_MAX_CHARS) -> PreparedText:
    """Làm sạch và cắt text nếu quá dài. Cắt tại khoảng trắng gần nhất nếu không mất quá 20% đoạn cuối."""
    if max_chars < 1:
        raise ValueError("max_chars phải >= 1")
    cleaned = clean_text(raw)
    if len(cleaned) <= max_chars:
        return PreparedText(raw=raw, text=cleaned, truncated=False, cleaned_length=len(cleaned))
    cut = cleaned[:max_chars]
    boundary = max(cut.rfind(" "), cut.rfind("\n"))
    if boundary >= int(max_chars * 0.8):
        cut = cut[:boundary]
    return PreparedText(raw=raw, text=cut.rstrip(), truncated=True, cleaned_length=len(cleaned))

def _units(raw: str) -> list[tuple[int, int]]:
    """Chia raw thành các đơn vị (ký tự gốc + các dấu kết hợp theo sau), để NFD/NFC không làm lệch vị trí."""
    spans: list[tuple[int, int]] = []
    start = 0
    for i in range(1, len(raw) + 1):
        if i == len(raw) or not unicodedata.combining(raw[i]):
            spans.append((start, i))
            start = i
    return spans if raw else []


def _normalize_with_map(raw: str) -> tuple[str, list[tuple[int, int]]]:
    """Dạng so khớp (NFC + casefold + gộp khoảng trắng, bỏ ký tự vô hình) và vị trí raw của từng ký tự."""
    chars: list[str] = []
    spans: list[tuple[int, int]] = []
    for start, end in _units(raw):
        unit = raw[start:end]
        base = unit[0]
        if _is_dropped(base):
            continue
        if base.isspace():
            if chars and chars[-1] != " ":
                chars.append(" ")
                spans.append((start, end))
            continue
        for ch in unicodedata.normalize("NFC", unit).casefold():
            chars.append(ch)
            spans.append((start, end))
    while chars and chars[-1] == " ":
        chars.pop()
        spans.pop()
    return "".join(chars), spans

def locate_evidence(raw: str, evidence: str) -> str | None:
    """Trả về đoạn NGUYÊN VĂN trong raw tương ứng với evidence, hoặc None nếu không tìm thấy.

    Thứ tự: khớp chính xác → khớp sau chuẩn hóa (NFC, không phân biệt hoa thường, gộp khoảng trắng).
    Không khớp bỏ dấu tiếng Việt ("nong" ≠ "nóng"). Evidence không có chữ/số nào thì coi như không grounded.
    """
    needle = evidence.strip(_EVIDENCE_WRAPPERS)
    if not needle or not any(ch.isalnum() for ch in needle):
        return None
    index = raw.find(needle)
    if index >= 0:
        return raw[index : index + len(needle)]
    norm_raw, spans = _normalize_with_map(raw)
    norm_needle, _ = _normalize_with_map(needle)
    if not norm_needle:
        return None
    index = norm_raw.find(norm_needle)
    if index < 0:
        return None
    start = spans[index][0]
    end = spans[index + len(norm_needle) - 1][1]
    return raw[start:end]


def quote_safe_text(text: str) -> str:
    """Bản text gửi model ở lần đầu: đổi dấu " thành ' (cùng độ dài, ký tự đổi 1-1).

    Model E1 chép evidence nguyên văn nhưng không escape " trong JSON -> output hỏng (25/28 lỗi production 2026-12-02).
    Đổi dấu lại có thể làm hỏng review dùng " làm ký hiệu inch (vd. 'macbook 12"' thành '12\'' -> model lặp tới hết
    token), nên AbsaCore thử lại với text gốc khi lần đầu ra invalid_output. Request (DI) luôn mang text gốc.
    """
    return text.replace('"', "'")


def restore_evidence_quotes(result, *, sent: str, original: str):
    """Evidence tìm trên text đã gửi -> lấy đúng đoạn đó trên text gốc (đổi dấu giữ nguyên vị trí ký tự)."""
    if sent == original or not result.predictions:
        return result
    restored = []
    for p in result.predictions:
        index = sent.find(p.evidence_text) if p.evidence_grounded else -1
        if index >= 0:
            p = p.model_copy(update={"evidence_text": original[index : index + len(p.evidence_text)]})
        restored.append(p)
    return result.model_copy(update={"predictions": restored})

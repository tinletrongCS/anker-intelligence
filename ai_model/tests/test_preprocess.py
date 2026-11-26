import unicodedata

from src.preprocess import clean_text, locate_evidence, prepare_text

NFD_REVIEW = unicodedata.normalize("NFD", "Sạc nhanh nhưng NÓNG quá")


def test_nfc_normalization():
    assert clean_text(NFD_REVIEW) == "Sạc nhanh nhưng NÓNG quá"
    assert unicodedata.is_normalized("NFC", clean_text(NFD_REVIEW))


def test_control_and_invisible_characters_removed():
    assert clean_text("Sạc​ nhanh\x07﻿, ổn­") == "Sạc nhanh, ổn"


def test_whitespace_collapsed_but_line_breaks_kept():
    assert clean_text("  Sạc   nhanh\t\tlắm \r\n\n\n  nhưng nóng  ") == "Sạc nhanh lắm\nnhưng nóng"


def test_teencode_and_wording_untouched():
    text = "ko đc nhanh lắm, sac hok vô mấy"
    assert clean_text(text) == text


def test_prepare_keeps_raw_and_flags_no_truncation():
    prepared = prepare_text(NFD_REVIEW)
    assert prepared.raw == NFD_REVIEW
    assert prepared.truncated is False


def test_truncation_is_recorded_at_word_boundary():
    raw = "nóng " * 100
    prepared = prepare_text(raw, max_chars=52)
    assert prepared.truncated is True
    assert prepared.cleaned_length == len(clean_text(raw))
    assert len(prepared.text) <= 52 and not prepared.text.endswith(" ")
    assert prepared.text.split(" ")[-1] == "nóng"


# --- Evidence grounding: luôn trả lát cắt NGUYÊN VĂN của text gốc ------------


def test_exact_evidence():
    assert locate_evidence("Sạc nhanh nhưng nóng.", "nóng") == "nóng"


def test_case_insensitive_match_returns_raw_slice():
    assert locate_evidence("Sạc nhanh nhưng NÓNG quá", "nóng quá") == "NÓNG quá"


def test_nfd_raw_and_nfc_evidence_returns_raw_slice():
    located = locate_evidence(NFD_REVIEW, "nóng quá")
    assert located is not None
    assert located in NFD_REVIEW  # đúng từng code point của text gốc (dạng NFD)
    assert unicodedata.normalize("NFC", located) == "NÓNG quá"


def test_whitespace_and_quotes_tolerated():
    raw = "Dây   chắc,\nsạc nhanh ổn định"
    assert locate_evidence(raw, "“chắc, sạc nhanh”") == "chắc,\nsạc nhanh"


def test_paraphrase_or_missing_diacritics_not_grounded():
    assert locate_evidence("Sạc nhanh nhưng nóng.", "sạc chậm") is None
    assert locate_evidence("Sạc nhanh nhưng nóng.", "nong") is None


def test_punctuation_only_evidence_not_grounded():
    assert locate_evidence("Tốt!!!", "!!!") is None
    assert locate_evidence("Tốt", "  ") is None

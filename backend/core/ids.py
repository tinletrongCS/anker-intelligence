"""Mã công khai trên URL (review_uid, product_uid) và cursor phân trang.

Không đưa review_key/username ra URL (quy tắc trong 08_API_Contract mục C).
"""

import base64
import binascii
import json

from core.errors import AppError

REVIEW_PREFIX = "rv_"
PRODUCT_PREFIX = "p_"


def encode_uid(prefix: str, internal_id: int) -> str:
    return f"{prefix}{internal_id:03d}"


def decode_uid(prefix: str, uid: str) -> int | None:
    digits = uid[len(prefix) :] if uid.startswith(prefix) else ""
    if not (digits.isascii() and digits.isdigit()):
        return None
    return int(digits)


def encode_cursor(last_id: int) -> str:
    raw = json.dumps({"after": last_id}).encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def decode_cursor(cursor: str | None) -> int | None:
    """Cursor là mã opaque; frontend chỉ gửi lại nguyên văn next_cursor."""
    if cursor is None:
        return None
    try:
        payload = json.loads(base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4)))
        after = payload["after"]
        if not isinstance(after, int) or isinstance(after, bool) or after < 1:
            raise ValueError(after)
        return after
    except (ValueError, KeyError, TypeError, binascii.Error):
        raise AppError(422, "INVALID_CURSOR", "Tham số cursor không hợp lệ.") from None

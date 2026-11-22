from datetime import UTC, datetime, timedelta, timezone

# Mọi thời gian API trả ra đều có múi giờ +07:00 (quy tắc 4 trong tab 06)
ICT = timezone(timedelta(hours=7), name="ICT")


def utc_now() -> datetime:
    return datetime.now(UTC)


def to_ict(dt: datetime) -> datetime:
    """Datetime không có tzinfo được hiểu là UTC (SQLite trong test trả về naive)."""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(ICT)


def to_ict_iso(dt: datetime) -> str:
    return to_ict(dt).isoformat(timespec="seconds")

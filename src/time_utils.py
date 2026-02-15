"""
Centralized time handling for Gmail–Calendar sync.
All calendar window and RFC3339 logic lives here; no duplicated datetime logic elsewhere.
"""
from __future__ import annotations

from datetime import datetime, timedelta
from typing import Optional
from zoneinfo import ZoneInfo


def get_now_tz(tz_name: str) -> datetime:
    """Return current time in the given timezone (timezone-aware)."""
    return datetime.now(ZoneInfo(tz_name))


def compute_calendar_window(
    now: Optional[datetime] = None,
    past_days: int = 10,
    future_days: int = 365,
    tz_name: str = "America/Montreal",
) -> tuple[datetime, datetime]:
    """
    Compute calendar sync window: (time_min, time_max).
    time_min = now - past_days, time_max = now + future_days.
    Uses timezone-aware datetimes in tz_name.
    """
    if now is None:
        now = get_now_tz(tz_name)
    elif now.tzinfo is None:
        now = now.replace(tzinfo=ZoneInfo(tz_name))
    else:
        now = now.astimezone(ZoneInfo(tz_name))
    time_min = now - timedelta(days=past_days)
    time_max = now + timedelta(days=future_days)
    return time_min, time_max


def to_rfc3339(dt: datetime) -> str:
    """Format datetime as RFC3339 with offset (for Calendar API)."""
    if dt.tzinfo is None:
        raise ValueError("to_rfc3339 requires timezone-aware datetime")
    return dt.isoformat()


def ensure_tz(dt: datetime, tz_name: str) -> datetime:
    """If naive, localize to tz_name; if aware, convert to tz_name."""
    z = ZoneInfo(tz_name)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=z)
    return dt.astimezone(z)

"""
Google Calendar API client: create, update, list events.
All datetimes normalized via time_utils; calendar window is dynamic (no hardcoded years).
"""
from __future__ import annotations

import logging
from datetime import datetime
from typing import Optional

from .auth import build_calendar_service
from .config import CAL_WINDOW_FUTURE_DAYS, CAL_WINDOW_PAST_DAYS, TIMEZONE
from .time_utils import ensure_tz, compute_calendar_window

logger = logging.getLogger(__name__)

DEFAULT_TZ = "America/Montreal"


def _normalize_dt(dt: datetime, tz: str) -> datetime:
    """Ensure datetime is timezone-aware in given TZ for Calendar API."""
    return ensure_tz(dt, tz)


def create_or_update_event(
    title: str,
    start_datetime: datetime,
    end_datetime: datetime,
    timezone: str = DEFAULT_TZ,
    location: Optional[str] = None,
    description: Optional[str] = None,
    meeting_url: Optional[str] = None,
    source_message_id: Optional[str] = None,
    existing_event_id: Optional[str] = None,
) -> str:
    """
    Create or update a calendar event on the user's primary calendar.
    Returns the event ID.
    """
    service = build_calendar_service()

    # Build description with source reference for traceability
    desc_parts = []
    if description:
        desc_parts.append(description)
    if source_message_id:
        desc_parts.append(f"\n[Source: Gmail message {source_message_id}]")
    full_description = "\n".join(desc_parts).strip() if desc_parts else None

    # Include meeting URL in location or description if present
    loc = location or ""
    if meeting_url:
        if loc:
            loc = f"{loc}\n{meeting_url}"
        else:
            loc = meeting_url

    start_dt = _normalize_dt(start_datetime, timezone)
    end_dt = _normalize_dt(end_datetime, timezone)

    time_min, time_max = compute_calendar_window(
        past_days=CAL_WINDOW_PAST_DAYS,
        future_days=CAL_WINDOW_FUTURE_DAYS,
        tz_name=timezone,
    )
    if start_dt < time_min or start_dt > time_max:
        raise ValueError(
            f"Refusing to create event: start {start_dt.isoformat()} outside calendar window "
            f"[{time_min.isoformat()}, {time_max.isoformat()}] title={title!r} timezone={timezone}"
        )
    if end_dt < time_min or end_dt > time_max:
        raise ValueError(
            f"Refusing to create event: end {end_dt.isoformat()} outside calendar window "
            f"[{time_min.isoformat()}, {time_max.isoformat()}] title={title!r} timezone={timezone}"
        )

    logger.info(
        "Calendar %s: title=%r start=%s end=%s timezone=%s existing_event_id=%s",
        "update" if existing_event_id else "insert",
        title,
        start_dt.isoformat(),
        end_dt.isoformat(),
        timezone,
        existing_event_id or "(new)",
    )
    event_body = {
        "summary": title,
        "description": full_description,
        "location": loc or None,
        "start": {
            "dateTime": start_dt.isoformat(),
            "timeZone": timezone,
        },
        "end": {
            "dateTime": end_dt.isoformat(),
            "timeZone": timezone,
        },
    }

    if existing_event_id:
        event = (
            service.events()
            .update(
                calendarId="primary",
                eventId=existing_event_id,
                body=event_body,
            )
            .execute()
        )
        logger.info("Updated calendar event %s", existing_event_id)
    else:
        event = (
            service.events()
            .insert(calendarId="primary", body=event_body)
            .execute()
        )
        logger.info("Created calendar event %s", event["id"])

    return event["id"]


def delete_event(event_id: str) -> None:
    """Delete a calendar event by ID from the user's primary calendar."""
    service = build_calendar_service()
    service.events().delete(calendarId="primary", eventId=event_id).execute()
    logger.info("Deleted calendar event %s", event_id)

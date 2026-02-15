"""
Event extraction: ICS (priority 1), Gemini (priority 2), regex/dateparser (priority 3).
Strict validation, timezone normalization (America/Montreal), anti-false-positive filter.
Rate limiting and 429 handling for Gemini.
"""
from __future__ import annotations

import json
import logging
import re
import time
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Optional
from zoneinfo import ZoneInfo

import dateutil.parser
from dateparser import parse as dateparser_parse

from .config import (
    CAL_WINDOW_FUTURE_DAYS,
    CAL_WINDOW_PAST_DAYS,
    GEMINI_API_KEY,
    GEMINI_MODEL,
    LLM_MIN_INTERVAL_MS,
    MAX_LLM_CALLS_PER_RUN,
)
from .gmail_client import ParsedMessage
from .time_utils import compute_calendar_window, get_now_tz, ensure_tz

if TYPE_CHECKING:
    from typing import Any

logger = logging.getLogger(__name__)

DEFAULT_TZ = "America/Montreal"
_MAX_DURATION_HOURS = 8
_MAX_START_AGE_DAYS = 60
_SCHEDULING_INTENT_WORDS = (
    "invite", "invitation", "scheduled", "calendar", "join",
    "meeting at", "interview at", "call at", "sync at", "interview", "meeting",
)
_RELATIVE_TIME_KEYWORDS = (
    "tomorrow", "next week", "next monday", "next tuesday", "next wednesday",
    "next thursday", "next friday", "next saturday", "next sunday",
    "in 2 days", "in 3 days", "in 1 day", "next week same day",
)

# Regex for explicit time reference: "5pm", "5:30 pm", "17:00", "10am", "noon", "midnight"
_TIME_REFERENCE_PATTERN = re.compile(
    r"\b(\d{1,2}(?::\d{2})?\s*(?:am|pm|AM|PM)|noon|midnight|\d{1,2}:\d{2})\b",
    re.IGNORECASE,
)


def has_time_or_relative_reference(text: str) -> bool:
    """True if text has explicit time (5pm, noon) OR relative keywords (tomorrow, next week)."""
    if not text:
        return False
    t = text.lower()
    if _TIME_REFERENCE_PATTERN.search(text):
        return True
    return any(kw in t for kw in _RELATIVE_TIME_KEYWORDS)

# dateutil tzinfos: EST/EDT -> America/Montreal (fix UnknownTimezoneWarning)
_MONTREAL = ZoneInfo(DEFAULT_TZ)
_TZINFOS = {
    "EST": _MONTREAL,
    "EDT": _MONTREAL,
    "CST": ZoneInfo("America/Chicago"),
    "CDT": ZoneInfo("America/Chicago"),
}

LLM_OUTPUT_SCHEMA = """
{
  "is_event": true/false,
  "title": "string",
  "start_iso": "YYYY-MM-DDTHH:MM:SS",
  "end_iso": "YYYY-MM-DDTHH:MM:SS",
  "timezone": "America/Montreal",
  "location": null or "string",
  "meeting_url": null or "string",
  "notes": "string"
}
"""


def normalize_dt(dt: datetime, tz: str = DEFAULT_TZ) -> datetime:
    """
    If naive -> attach TZ. If aware -> convert to TZ.
    Use for all datetime comparisons and before passing to Calendar API.
    """
    return ensure_tz(dt, tz)


def _strip_single_letter_tz(s: str) -> str:
    """Strip trailing single-letter timezone tokens (C, D, B) that dateutil misparses."""
    return re.sub(r"\s+[A-Z]\s*$", " ", s.strip()).strip()


def _parse_ics_datetime(value: str) -> tuple[datetime, str]:
    """Parse ICS DTSTART/DTEND. Uses tzinfos for EST/EDT. Returns (datetime, tz_str)."""
    value = _strip_single_letter_tz(value.strip())
    tz_str = DEFAULT_TZ
    if value.endswith("Z"):
        value = value[:-1] + "+00:00"
        tz_str = "UTC"
    try:
        dt = dateutil.parser.parse(value, tzinfos=_TZINFOS)
        return normalize_dt(dt, DEFAULT_TZ), tz_str
    except Exception as e:
        logger.warning("ICS datetime parse failed for %r: %s", value, e)
        raise


def _sanity_check_datetimes(
    start_dt: datetime,
    end_dt: datetime,
    from_ics: bool,
    tz: str = DEFAULT_TZ,
) -> Optional[str]:
    """
    Reject invalid ranges. Returns None if OK, else reason string.
    - Start/end within calendar window (dynamic)
    - Duration > 0 and <= 8 hours (unless ICS)
    - Start not older than 60 days (unless ICS)
    """
    start = normalize_dt(start_dt, tz)
    end = normalize_dt(end_dt, tz)

    time_min, time_max = compute_calendar_window(
        past_days=CAL_WINDOW_PAST_DAYS,
        future_days=CAL_WINDOW_FUTURE_DAYS,
        tz_name=tz,
    )
    if start < time_min or start > time_max:
        return f"start {start.isoformat()} outside calendar window [{time_min.isoformat()}, {time_max.isoformat()}]"
    if end < time_min or end > time_max:
        return f"end {end.isoformat()} outside calendar window [{time_min.isoformat()}, {time_max.isoformat()}]"

    duration = (end - start).total_seconds() / 3600
    if duration <= 0:
        return "duration <= 0"
    if not from_ics and duration > _MAX_DURATION_HOURS:
        return f"duration {duration:.1f}h > {_MAX_DURATION_HOURS}h (non-ICS)"

    now = get_now_tz(tz)
    age_days = (now - start).days
    if not from_ics and age_days > _MAX_START_AGE_DAYS:
        return f"start {age_days} days in the past (non-ICS)"

    return None


class ExtractedEvent:
    """Structured event for calendar sync (dataclass-like)."""

    __slots__ = (
        "title", "start_datetime", "end_datetime", "timezone",
        "location", "description", "meeting_url", "source_message_id",
        "confidence", "from_ics",
    )

    def __init__(
        self,
        title: str,
        start_datetime: datetime,
        end_datetime: datetime,
        timezone: str,
        location: Optional[str] = None,
        description: Optional[str] = None,
        meeting_url: Optional[str] = None,
        source_message_id: str = "",
        confidence: float = 0.0,
        from_ics: bool = False,
    ):
        self.title = title
        self.start_datetime = start_datetime
        self.end_datetime = end_datetime
        self.timezone = timezone
        self.location = location
        self.description = description
        self.meeting_url = meeting_url
        self.source_message_id = source_message_id
        self.confidence = confidence
        self.from_ics = from_ics


def parse_ics(ics_content: str) -> Optional[ExtractedEvent]:
    """Parse ICS (text/calendar). Extracts DTSTART, DTEND, SUMMARY, LOCATION. All datetimes normalized."""
    ics = ics_content.replace("\r\n", "\n").replace("\r", "\n")
    lines = ics.split("\n")
    unfolded = []
    current = ""
    for line in lines:
        if line.startswith(" ") or line.startswith("\t"):
            current += line[1:]
        else:
            if current:
                unfolded.append(current)
            current = line
    if current:
        unfolded.append(current)

    props = {}
    for line in unfolded:
        if ":" in line:
            key, _, val = line.partition(":")
            base_key = key.split(";")[0].strip()
            props[base_key.upper()] = val.strip()

    dtstart = props.get("DTSTART")
    dtend = props.get("DTEND")
    if not dtstart:
        return None

    try:
        start_dt, tz_str = _parse_ics_datetime(dtstart)
    except Exception:
        return None

    if dtend:
        try:
            end_dt, _ = _parse_ics_datetime(dtend)
        except Exception:
            end_dt = start_dt + timedelta(hours=1)
    else:
        end_dt = start_dt + timedelta(hours=1)

    err = _sanity_check_datetimes(start_dt, end_dt, from_ics=True)
    if err:
        logger.warning("ICS sanity check failed: %s", err)
        return None

    summary = props.get("SUMMARY", "Meeting")
    location = props.get("LOCATION") or None

    return ExtractedEvent(
        title=summary,
        start_datetime=start_dt,
        end_datetime=end_dt,
        timezone=DEFAULT_TZ,
        location=location,
        description=None,
        meeting_url=None,
        source_message_id="",
        confidence=1.0,
        from_ics=True,
    )


def has_time_reference(text: str) -> bool:
    """True if text contains explicit time reference (5pm, 17:00, noon, etc.)."""
    return bool(_TIME_REFERENCE_PATTERN.search(text or ""))


def should_attempt_gemini(message: ParsedMessage) -> tuple[bool, str]:
    """
    Prefilter: only attempt Gemini if message looks like a schedulable meeting.
    ICS messages don't need Gemini.
    Returns (attempt, reason).
    """
    if message.ics_content:
        return False, "ICS present; use ICS, skip Gemini"

    text = f"{message.subject} {message.body_text} {message.snippet}"
    text_lower = text.lower()

    has_meeting_link = bool(
        message.meeting_url
        and any(
            x in (message.meeting_url or "")
            for x in ("meet.google.com", "zoom.us", "teams.microsoft.com")
        )
    )
    has_intent = any(w in text_lower for w in _SCHEDULING_INTENT_WORDS)
    has_time_or_relative = has_time_or_relative_reference(text)

    if not (has_meeting_link or has_intent):
        return False, "no meeting link or scheduling intent (newsletter)"

    if not has_time_or_relative:
        return False, "no explicit time or relative phrase (newsletter)"

    return True, "pass"


def should_call_llm(
    message: ParsedMessage,
    default_tz: str,
) -> tuple[bool, str]:
    """
    Whether to use LLM for this message. Reduces unnecessary calls.
    - If has_ics: no (use ICS).
    - If meeting link but no dates in body: prefer regex/dateparser before LLM.
    - Else: use should_attempt_gemini (meeting link or intent + time phrase).
    Returns (call_llm, reason).
    """
    if message.ics_content:
        return False, "ICS present; use ICS, skip Gemini"
    attempt, reason = should_attempt_gemini(message)
    if not attempt:
        return False, reason
    # Prefer regex/dateparser before LLM when we can extract dates from body
    if regex_can_extract(message, default_tz):
        return False, "prefer regex/dateparser before LLM (dates found in body)"
    return True, "pass"


def _is_rate_limit_error(exc: BaseException) -> bool:
    """True if exception indicates 429 RESOURCE_EXHAUSTED."""
    msg = str(exc).lower()
    return "429" in msg or "resource_exhausted" in msg or "rate limit" in msg


def extract_event_with_gemini(
    email_text: str,
    now: datetime,
    tz: str,
    model: str = GEMINI_MODEL,
    api_key: Optional[str] = None,
    llm_state: Optional[dict[str, Any]] = None,
) -> Optional[dict]:
    """
    Gemini extraction (Developer API). Returns strict JSON dict or None.
    On 429: appends message_id to llm_state["deferred_ids"], sets stopped=True.
    Uses llm_state for rate limit: calls_remaining, deferred_ids, stopped.
    Sleeps LLM_MIN_INTERVAL_MS between calls.
    """
    api_key = api_key or GEMINI_API_KEY
    if not api_key:
        logger.info("Gemini unavailable: GEMINI_API_KEY and GOOGLE_API_KEY not set")
        return None

    try:
        from langchain_google_genai import ChatGoogleGenerativeAI
    except ImportError as e:
        logger.warning("Gemini unavailable: langchain_google_genai not installed (%s)", e)
        return None

    if llm_state:
        if llm_state.get("stopped"):
            return None
        if llm_state.get("calls_remaining", 0) <= 0:
            return None
        time.sleep(LLM_MIN_INTERVAL_MS / 1000.0)
        llm_state["calls_remaining"] = llm_state.get("calls_remaining", 1) - 1

    current_date = now.strftime("%Y-%m-%d")
    current_datetime = now.strftime("%Y-%m-%d %H:%M:%S")

    prompt = f"""You are an event extractor. Extract meeting/interview events from emails.
Current date: {current_date}
Current datetime: {current_datetime}
Timezone: {tz}

Resolve relative phrases into absolute ISO datetimes in {tz}:
- "tomorrow" -> next calendar day
- "next week same day" -> same weekday next week
- "next Monday" / "next Friday" -> next occurrence
- "next week" -> one week from today
- "in 2 days" -> 2 days from today
Output times as ISO 8601 (e.g. 2025-02-20T14:00:00). Default duration 60 minutes if missing.

Only set is_event=true if the email clearly describes a scheduled meeting/interview with a resolvable time.
If it is a newsletter, blog, or no clear time, set is_event=false and put reason in notes.

Respond with ONLY valid JSON, no other text:
{LLM_OUTPUT_SCHEMA}

Email:
{email_text}
"""

    max_429_retries = 3
    last_exc = None
    for attempt in range(max_429_retries + 1):
        try:
            llm = ChatGoogleGenerativeAI(model=model, temperature=0, api_key=api_key)
            response = llm.invoke(prompt)
            content = (response.content or "").strip()

            if "```json" in content:
                content = content.split("```json")[1].split("```")[0].strip()
            elif "```" in content:
                content = content.split("```")[1].split("```")[0].strip()

            return json.loads(content)
        except json.JSONDecodeError as e:
            logger.warning("Gemini API: invalid JSON in response (%s)", e)
            return None
        except Exception as e:
            last_exc = e
            if _is_rate_limit_error(e) and attempt < max_429_retries and llm_state is not None:
                backoff_s = min(60, 2 ** (attempt + 1))
                logger.warning(
                    "Gemini API 429 (attempt %d/%d): sleeping %.0fs then retry: %s",
                    attempt + 1, max_429_retries + 1, backoff_s, e,
                )
                time.sleep(backoff_s)
                continue
            break

    if last_exc and _is_rate_limit_error(last_exc):
        logger.warning("Gemini API 429 after retries; deferring message: %s", last_exc)
        if llm_state is not None:
            llm_state["stopped"] = True
            mid = llm_state.get("current_message_id")
            if mid:
                llm_state.setdefault("deferred_ids", []).append(mid)
    elif last_exc:
        logger.warning("Gemini API error: %s", last_exc)
    return None


def _llm_extract(
    message: ParsedMessage,
    default_tz: str,
    model: str = GEMINI_MODEL,
    llm_state: Optional[dict[str, Any]] = None,
) -> Optional[ExtractedEvent]:
    """Gemini extraction with strict validation and normalization."""
    email_text = (
        f"Subject: {message.subject}\n"
        f"From: {message.from_addr}\n"
        f"Date header: {message.date or 'N/A'}\n"
        f"Snippet: {message.snippet}\n"
        f"Body: {message.body_text[:2000]}\n"
        f"Meeting link: {message.meeting_url or 'none'}"
    )
    now = datetime.now(ZoneInfo(default_tz))
    if llm_state is not None:
        llm_state["current_message_id"] = message.message_id
    data = extract_event_with_gemini(
        email_text, now, default_tz,
        model=model,
        api_key=GEMINI_API_KEY,
        llm_state=llm_state,
    )
    if not data or not data.get("is_event", False):
        return None

    start_iso = data.get("start_iso")
    end_iso = data.get("end_iso")
    if not start_iso or not end_iso:
        return None

    try:
        start_dt = datetime.fromisoformat(start_iso.replace("Z", "+00:00"))
        end_dt = datetime.fromisoformat(end_iso.replace("Z", "+00:00"))
    except (ValueError, TypeError):
        return None

    start_dt = normalize_dt(start_dt, default_tz)
    end_dt = normalize_dt(end_dt, default_tz)
    if end_dt <= start_dt:
        end_dt = start_dt + timedelta(hours=1)

    err = _sanity_check_datetimes(start_dt, end_dt, from_ics=False, tz=default_tz)
    if err:
        logger.info("LLM sanity check failed: %s", err)
        return None

    # Do NOT trust LLM timezone; force default_tz (America/Montreal)
    title = (data.get("title") or message.subject or "Meeting")[:100]
    return ExtractedEvent(
        title=title,
        start_datetime=start_dt,
        end_datetime=end_dt,
        timezone=default_tz,
        location=data.get("location"),
        description=data.get("notes"),
        meeting_url=data.get("meeting_url") or message.meeting_url,
        source_message_id=message.message_id,
        confidence=0.9,
        from_ics=False,
    )


# Safe date patterns (avoid parsing header fragments); require 4-digit year 20xx
_DATE_TIME_PATTERNS = [
    r"\d{4}-\d{2}-\d{2}\s+\d{1,2}:\d{2}(?:\s*(?:AM|PM|am|pm))?",
    r"\d{1,2}[/-]\d{1,2}[/-]20\d{2}\s+\d{1,2}:\d{2}",
    r"(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun)[a-z]*,?\s+\d{1,2}\s+(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)[a-z]*\.?\s+20\d{2}\s+\d{1,2}:\d{2}",
]


def _extract_dates_rules(text: str, default_tz: str) -> Optional[tuple[datetime, datetime]]:
    """Rule-based extraction. Only patterns with 20xx years; use dateparser with timezone."""
    candidates = []
    for pattern in _DATE_TIME_PATTERNS:
        for m in re.finditer(pattern, text, re.IGNORECASE):
            span = m.group(0)
            try:
                dt = dateparser_parse(
                    span,
                    settings={
                        "RETURN_AS_TIMEZONE_AWARE": False,
                        "TIMEZONE": default_tz,
                    },
                )
                time_min, time_max = compute_calendar_window(
                    past_days=CAL_WINDOW_PAST_DAYS,
                    future_days=CAL_WINDOW_FUTURE_DAYS,
                    tz_name=default_tz,
                )
                if dt and time_min <= ensure_tz(dt, default_tz) <= time_max:
                    candidates.append(dt)
            except Exception:
                pass

    if not candidates:
        return None

    candidates = sorted(set(candidates))
    start = candidates[0]
    end = candidates[1] if len(candidates) > 1 and candidates[1] > start else start + timedelta(hours=1)
    return start, end


def _extract_title_from_subject(subject: str) -> str:
    for prefix in ["Re:", "Fwd:", "FW:", "Fw:", "Invitation:", "Meeting:"]:
        if subject.lower().startswith(prefix.lower()):
            subject = subject[len(prefix):].strip()
    return (subject or "Meeting")[:100]


def regex_can_extract(message: ParsedMessage, default_tz: str) -> bool:
    """True if rule-based regex can find clear date patterns in the message."""
    text = f"{message.subject}\n{message.body_text}"
    return _extract_dates_rules(text, default_tz) is not None


def _rule_based_extract(message: ParsedMessage, default_tz: str) -> Optional[ExtractedEvent]:
    """Fallback: regex + dateparser only (no fuzzy header parsing)."""
    text = f"{message.subject}\n{message.body_text}"
    parsed = _extract_dates_rules(text, default_tz)
    if not parsed:
        return None
    start, end = parsed
    start = normalize_dt(start, default_tz)
    end = normalize_dt(end, default_tz)
    err = _sanity_check_datetimes(start, end, from_ics=False, tz=default_tz)
    if err:
        logger.debug("Rule-based sanity check failed: %s", err)
        return None
    title = _extract_title_from_subject(message.subject)
    return ExtractedEvent(
        title=title,
        start_datetime=start,
        end_datetime=end,
        timezone=default_tz,
        location=None,
        description=(message.snippet or "")[:500],
        meeting_url=message.meeting_url,
        source_message_id=message.message_id,
        confidence=0.6,
        from_ics=False,
    )


def should_create_event(message: ParsedMessage, extracted: ExtractedEvent) -> tuple[bool, str]:
    """
    Create event ONLY if:
    - ICS exists, OR
    - (meeting link exists AND explicit time reference exists), OR
    - (scheduling intent words AND explicit time reference exists)
    If no time reference and no ICS => SKIP even with meeting link.
    Returns (should_create, reason).
    """
    has_ics = bool(message.ics_content)
    has_meeting_url = bool(
        extracted.meeting_url
        and any(
            x in (extracted.meeting_url or "")
            for x in ("meet.google.com", "zoom.us", "teams.microsoft.com")
        )
    )
    text = f"{message.subject} {message.body_text} {message.snippet}"
    text_lower = text.lower()
    has_intent = any(w in text_lower for w in _SCHEDULING_INTENT_WORDS)
    has_time = has_time_reference(text)

    if has_ics:
        return True, "ICS invite found"
    if has_meeting_url and has_time:
        return True, "meeting_url + explicit time reference"
    if has_intent and has_time:
        return True, "scheduling intent + explicit time reference"
    if has_meeting_url and not has_time:
        return False, "meeting link present but no explicit time reference"
    if has_intent and not has_time:
        return False, "scheduling intent but no explicit time reference"
    return False, "no strong signal (ICS / meeting link + time / intent + time)"


def extract_event(
    message: ParsedMessage,
    default_tz: str = DEFAULT_TZ,
    skip_reason: Optional[list[str]] = None,
    llm_state: Optional[dict[str, Any]] = None,
    max_llm_calls: int = MAX_LLM_CALLS_PER_RUN,
) -> Optional[ExtractedEvent]:
    """
    Hybrid: ICS first, Gemini second (only if prefilter passes), regex fallback.
    All datetimes normalized. Sanity checks applied.
    On Gemini 429: llm_state["deferred_ids"] gets message_id; do NOT mark processed.
    """
    # Priority 1: ICS
    if message.ics_content:
        evt = parse_ics(message.ics_content)
        if evt:
            evt.source_message_id = message.message_id
            evt.meeting_url = evt.meeting_url or message.meeting_url
            return evt
        if skip_reason is not None:
            skip_reason.append("ICS parse failed")

    # Priority 2: Gemini (only if prefilter passes)
    attempt, prefilter_reason = should_attempt_gemini(message)
    if not attempt:
        if skip_reason is not None:
            skip_reason.append(prefilter_reason)
        return None

    state = llm_state or {}
    state.setdefault("calls_remaining", max_llm_calls)
    state.setdefault("deferred_ids", [])
    if state.get("calls_remaining", 0) <= 0 or state.get("stopped"):
        if skip_reason is not None:
            skip_reason.append("LLM call limit reached or stopped")
        return None

    evt = _llm_extract(message, default_tz, model=GEMINI_MODEL, llm_state=state)
    if evt:
        return evt
    if message.message_id in state.get("deferred_ids", []):
        if skip_reason is not None:
            skip_reason.append("DEFERRED: LLM_RATE_LIMIT")
        return None
    if skip_reason is not None:
        skip_reason.append("Gemini unavailable or is_event=false")

    # Priority 3: Regex/dateparser (safe only)
    evt = _rule_based_extract(message, default_tz)
    if evt:
        return evt
    if skip_reason is not None:
        skip_reason.append("No valid dates (regex/dateparser)")
    return None

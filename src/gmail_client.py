"""
Gmail API client: search, fetch message, decode parts.
Robust ICS detection: text/calendar, application/ics, application/icalendar, filename .ics.
Multipart traversal recurses even when container has no body.data.
Date header kept as string (not parsed to datetime).
"""
from __future__ import annotations

import base64
import logging
import re
from dataclasses import dataclass
from typing import Optional

from .auth import build_gmail_service

logger = logging.getLogger(__name__)


@dataclass
class ParsedMessage:
    """Parsed Gmail message with extracted fields."""

    message_id: str
    thread_id: str
    subject: str
    from_addr: str
    date: Optional[str]  # Raw Date header string, not parsed
    snippet: str
    body_text: str
    ics_content: Optional[str] = None
    meeting_url: Optional[str] = None


# ICS MIME types and filename suffixes for detection
_ICS_MIME_TYPES = frozenset((
    "text/calendar",
    "application/ics",
    "application/icalendar",
))

# Regex patterns for meeting links
MEETING_LINK_PATTERNS = [
    (r"https?://(?:meet\.)?google\.com/[a-zA-Z0-9_-]+", "Google Meet"),
    (r"https?://zoom\.us/j/\d+[^\s]*", "Zoom"),
    (r"https?://[a-zA-Z0-9.-]*zoom\.us/j/\d+[^\s]*", "Zoom"),
    (r"https?://teams\.microsoft\.com/l/meetup-join/[^\s]+", "Microsoft Teams"),
]


def search_messages(query: str, max_results: int = 50) -> list[str]:
    """
    Search Gmail for messages matching query.
    Returns list of message IDs.
    """
    service = build_gmail_service()
    results = (
        service.users()
        .messages()
        .list(userId="me", q=query, maxResults=max_results)
        .execute()
    )
    messages = results.get("messages", [])
    ids = [m["id"] for m in messages]
    logger.info("Found %d messages for query: %s", len(ids), query[:80])
    return ids


def _decode_part(part: dict) -> tuple[str, Optional[str]]:
    """Decode a single MIME part. Returns (mime_type, decoded_content)."""
    body = part.get("body", {})
    data = body.get("data")
    if not data:
        return (part.get("mimeType", ""), None)
    try:
        content = base64.urlsafe_b64decode(data)
        return (part.get("mimeType", ""), content.decode("utf-8", errors="replace"))
    except Exception as e:
        logger.warning("Failed to decode part: %s", e)
        return (part.get("mimeType", ""), None)


def _get_filename(part: dict) -> Optional[str]:
    """Get filename from part.filename, Content-Disposition, or Content-Type params."""
    fn = part.get("filename")
    if fn:
        return fn
    for h in part.get("headers", []):
        name = (h.get("name") or "").lower()
        if name == "content-disposition":
            val = h.get("value", "")
            if "filename=" in val.lower():
                m = re.search(r'filename=["\']?([^"\';]+)', val, re.I)
                return m.group(1).strip() if m else None
        if name == "content-type":
            val = h.get("value", "")
            if "name=" in val.lower():
                m = re.search(r'name=["\']?([^"\';]+)', val, re.I)
                return m.group(1).strip() if m else None
    return None


def _is_ics_part(part: dict) -> bool:
    """True if part is ICS (mime type or filename .ics)."""
    mime = (part.get("mimeType") or "").lower()
    if mime in _ICS_MIME_TYPES:
        return True
    fn = _get_filename(part)
    if fn and fn.lower().endswith(".ics"):
        return True
    return False


def _extract_body_and_ics(parts: list[dict]) -> tuple[str, Optional[str]]:
    """
    Recursively extract body text and ICS content.
    Recurse into multipart containers even when they have no body.data.
    """
    body_plain: Optional[str] = None
    body_html: Optional[str] = None
    ics_content: Optional[str] = None

    for part in parts:
        mime_type = part.get("mimeType", "")
        _, content = _decode_part(part)

        if mime_type and "multipart" in mime_type:
            subparts = part.get("parts", [])
            if subparts:
                sub_body, sub_ics = _extract_body_and_ics(subparts)
                body_plain = body_plain or (sub_body if sub_body else None)
                ics_content = ics_content or sub_ics
            continue

        if not content:
            continue

        if mime_type == "text/plain":
            body_plain = content
        elif mime_type == "text/html":
            body_html = content
        elif _is_ics_part(part):
            ics_content = content

    body = body_plain or (body_html if body_html else "")
    if body_html and not body_plain:
        body = re.sub(r"<[^>]+>", " ", body)
        body = re.sub(r"\s+", " ", body).strip()
    return body, ics_content


def get_message(message_id: str) -> Optional[ParsedMessage]:
    """
    Fetch full message and parse into ParsedMessage.
    Date header kept as raw string (not parsed to datetime).
    """
    service = build_gmail_service()
    try:
        msg = (
            service.users()
            .messages()
            .get(userId="me", id=message_id, format="full")
            .execute()
        )
    except Exception as e:
        logger.warning("Failed to fetch message %s: %s", message_id, e)
        return None

    headers = msg.get("payload", {}).get("headers", [])
    subject = next((h.get("value", "") for h in headers if (h.get("name") or "").lower() == "subject"), "")
    from_addr = next((h.get("value", "") for h in headers if (h.get("name") or "").lower() == "from"), "")
    date_str = next((h.get("value") for h in headers if (h.get("name") or "").lower() == "date"), None)
    snippet = msg.get("snippet", "")

    payload = msg.get("payload", {})
    parts = payload.get("parts", [])
    if not parts:
        _, content = _decode_part(payload)
        body = content or ""
        ics_content = None
    else:
        body, ics_content = _extract_body_and_ics(parts)

    meeting_url = None
    for pattern, _ in MEETING_LINK_PATTERNS:
        m = re.search(pattern, body + " " + snippet)
        if m:
            meeting_url = m.group(0)
            break
    if not meeting_url and ics_content:
        for pattern, _ in MEETING_LINK_PATTERNS:
            m = re.search(pattern, ics_content)
            if m:
                meeting_url = m.group(0)
                break

    return ParsedMessage(
        message_id=msg["id"],
        thread_id=msg["threadId"],
        subject=subject,
        from_addr=from_addr,
        date=date_str,
        snippet=snippet,
        body_text=body,
        ics_content=ics_content,
        meeting_url=meeting_url,
    )

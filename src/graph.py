"""
LangGraph definition for Gmail -> Calendar sync pipeline.

BATCH PROCESSING LOOP (LangGraph cycle):
  fetch_candidates -> split_into_batches -> parse_batch -> process_next_in_batch
       ^                      |                    |                    |
       |                      v                    v                    v
       |              [route_message] ---> [parse_ics | gemini_extract | regex_extract | mark_skipped]
       |                      |                    |                    |                    |
       |                      +--------------------+--------------------+--------------------+
       |                                              |
       |                                              v
       |                                    [after_branch] -> upsert_calendar -> persist_state -> END
       |                                              |
       +----------------------------------------------+  (if more batches, loop back to split_into_batches)

EXPLICIT BRANCHING (conditional edges from route_message):
  1) has_ics          -> parse_ics
  2) meeting_url      -> gemini_extract (respects MAX_LLM_CALLS, LLM_MIN_INTERVAL_MS)
  3) regex can dates  -> regex_extract
  4) else             -> mark_skipped

How to extend:
  - Retry loop for 429: add a retry node after gemini_extract that checks llm_state["deferred_ids"]
    and routes back to gemini_extract (with delay) or to regex_extract.
  - Human-in-the-loop: add interrupt_before=["persist_state"] and a human_review node that
    presents extracted_events for approval before persisting.
"""
from __future__ import annotations

import logging
import time
from datetime import datetime
from pathlib import Path
from typing import Literal, Optional, TypedDict

from langgraph.graph import END, StateGraph

from .calendar_client import create_or_update_event
from .config import BATCH_SIZE, LLM_MIN_INTERVAL_MS, MAX_LLM_CALLS_PER_RUN
from .decisions import Decision, DecisionReason, ExtractionDecision
from .extractors import (
    ExtractedEvent,
    normalize_dt,
    parse_ics as parse_ics_content,
    regex_can_extract,
    should_call_llm,
    should_create_event,
    should_attempt_gemini,
)
from .extractors import _llm_extract
from .extractors import _rule_based_extract
from .gmail_client import ParsedMessage, get_message, search_messages
from .store import (
    DEFAULT_DB_PATH,
    get_event_id,
    init_db,
    is_processed,
    mark_processed,
    record_run,
    upsert_mapping,
)

logger = logging.getLogger(__name__)

# Route names for conditional edges (must match node names)
RouteName = Literal["parse_ics", "gemini_extract", "regex_extract", "mark_skipped"]


class SyncState(TypedDict, total=False):
    """Typed state passed through graph nodes."""

    last_run: str
    messages: list[str]
    remaining_ids: list[str]
    current_batch_ids: list[str]
    batch_parsed: list[dict]
    current_parsed: dict | None
    parsed_messages: list[dict]
    extracted_events: list[dict]
    synced_results: list[dict]
    errors: list[str]
    marked_skipped_ids: list[str]
    gmail_query: str
    default_timezone: str
    db_path: str
    max_llm_calls: int
    dry_run: bool
    batch_size: int
    total_candidates: int
    new_messages: int
    events_created: int
    events_updated: int
    route: RouteName
    llm_state: dict
    # Flag: no more batches (split_into_batches sets this when remaining_ids is empty)
    no_more_batches: bool


def fetch_candidates(state: SyncState) -> dict:
    """
    Node: Search Gmail for meeting/interview messages.
    Fills remaining_ids with unprocessed message IDs.
    """
    logger.info("[fetch_candidates] Entering node: searching Gmail for candidates")
    query = state.get("gmail_query", "")
    db_path = state.get("db_path")
    path = Path(db_path) if db_path else DEFAULT_DB_PATH

    try:
        ids = search_messages(query)
        unprocessed = [i for i in ids if not is_processed(i, path)]
        logger.info(
            "[fetch_candidates] Decision: %d new messages (of %d total)",
            len(unprocessed),
            len(ids),
        )
        if ids:
            logger.info("[fetch_candidates] First 10 candidate IDs: %s", ids[:10])
        return {
            "messages": unprocessed,
            "remaining_ids": list(unprocessed),
            "current_batch_ids": [],
            "batch_parsed": [],
            "current_parsed": None,
            "parsed_messages": [],
            "extracted_events": [],
            "synced_results": [],
            "marked_skipped_ids": [],
            "total_candidates": len(ids),
            "new_messages": len(unprocessed),
            "events_created": 0,
            "events_updated": 0,
            "no_more_batches": False,
        }
    except Exception as e:
        logger.exception("[fetch_candidates] Failed: %s", e)
        return {"errors": state.get("errors", []) + [str(e)]}


def split_into_batches(state: SyncState) -> dict:
    """
    Loop controller: pop next BATCH_SIZE IDs from remaining_ids into current_batch_ids.
    If remaining_ids is empty, set no_more_batches=True and skip to upsert.
    """
    logger.info("[split_into_batches] Entering node")
    remaining = list(state.get("remaining_ids", []))
    batch_size = state.get("batch_size", BATCH_SIZE)

    if not remaining:
        logger.info("[split_into_batches] Decision: no more batches (remaining_ids empty)")
        return {"no_more_batches": True, "current_batch_ids": []}

    batch_ids = remaining[:batch_size]
    new_remaining = remaining[batch_size:]
    logger.info(
        "[split_into_batches] Decision: popped batch of %d IDs, %d remaining",
        len(batch_ids),
        len(new_remaining),
    )
    return {
        "remaining_ids": new_remaining,
        "current_batch_ids": batch_ids,
        "no_more_batches": False,
    }


def parse_batch(state: SyncState) -> dict:
    """
    Parse all messages in current_batch_ids via Gmail API.
    Produces batch_parsed: list of parsed message dicts.
    """
    batch_ids = state.get("current_batch_ids", [])
    errors = list(state.get("errors", []))
    logger.info("[parse_batch] Entering node: parsing %d messages", len(batch_ids))

    parsed = []
    for mid in batch_ids:
        try:
            msg = get_message(mid)
            if msg:
                parsed.append({
                    "message_id": msg.message_id,
                    "thread_id": msg.thread_id,
                    "subject": msg.subject,
                    "from_addr": msg.from_addr,
                    "date": msg.date,
                    "snippet": msg.snippet,
                    "body_text": msg.body_text,
                    "ics_content": msg.ics_content,
                    "meeting_url": msg.meeting_url,
                })
            else:
                errors.append(f"Parse {mid}: get_message returned None")
        except Exception as e:
            errors.append(f"Parse {mid}: {e}")

    logger.info("[parse_batch] Decision: parsed %d of %d messages", len(parsed), len(batch_ids))
    return {"batch_parsed": parsed, "errors": errors}


def process_next_in_batch(state: SyncState) -> dict:
    """
    Pop one message from batch_parsed into current_parsed for routing.
    If batch_parsed is empty, we should not reach this node (routing handles batch completion).
    """
    batch = list(state.get("batch_parsed", []))
    if not batch:
        logger.info("[process_next_in_batch] batch_parsed empty; nothing to process")
        return {"current_parsed": None}

    current = batch.pop(0)
    msg_id = current.get("message_id", "?")
    logger.info(
        "[process_next_in_batch] Entering node: processing message_id=%s subject=%r",
        msg_id,
        (current.get("subject") or "")[:50],
    )
    return {"batch_parsed": batch, "current_parsed": current}


def _log_message_decision(
    message_id: str,
    subject: str,
    has_ics: bool,
    meeting_url: Optional[str],
    decision: Decision,
    reason: DecisionReason,
    extracted: Optional[str],
) -> None:
    """One-line structured log per message."""
    logger.info(
        "message_id=%s subject=%s has_ics=%s meeting_url=%s decision=%s reason=%s extracted=%s",
        message_id,
        (subject or "")[:60],
        has_ics,
        meeting_url or "",
        decision.value,
        reason.value,
        extracted if extracted is not None else "none",
    )


def route_message(state: SyncState) -> dict:
    """
    Branch controller: explicit Decision + DecisionReason.
    Order: has_ics -> parse_ics; else should_call_llm + budget -> gemini; else regex_can_extract -> regex; else skip.
    """
    current = state.get("current_parsed")
    if not current:
        return {"route": "mark_skipped", "decision_reason": DecisionReason.NO_REGEX_DATES}

    default_tz = state.get("default_timezone", "America/Montreal")
    max_llm = state.get("max_llm_calls", MAX_LLM_CALLS_PER_RUN)
    llm_state = state.get("llm_state") or {}
    llm_state.setdefault("calls_remaining", max_llm)
    llm_state.setdefault("deferred_ids", [])
    llm_state.setdefault("stopped", False)

    msg = ParsedMessage(
        message_id=current["message_id"],
        thread_id=current.get("thread_id", ""),
        subject=current.get("subject", ""),
        from_addr=current.get("from_addr", ""),
        date=current.get("date"),
        snippet=current.get("snippet", ""),
        body_text=current.get("body_text", ""),
        ics_content=current.get("ics_content"),
        meeting_url=current.get("meeting_url"),
    )

    has_ics = bool(current.get("ics_content"))
    meeting_url_val = current.get("meeting_url") or ""

    # 1) ICS path
    if has_ics:
        return {"route": "parse_ics", "llm_state": llm_state, "current_parsed": current}

    # 2) LLM path: only if should_call_llm (prefers regex when dates in body) and budget
    call_llm, llm_reason = should_call_llm(msg, default_tz)
    budget_ok = llm_state.get("calls_remaining", 0) > 0 and not llm_state.get("stopped")

    if call_llm and budget_ok:
        return {"route": "gemini_extract", "llm_state": llm_state, "current_parsed": current}

    if call_llm and not budget_ok:
        if regex_can_extract(msg, default_tz):
            return {"route": "regex_extract", "llm_state": llm_state, "current_parsed": current}
        return {"route": "mark_skipped", "llm_state": llm_state, "decision_reason": DecisionReason.LLM_BUDGET_EXHAUSTED}

    # 3) Regex path
    if regex_can_extract(msg, default_tz):
        return {"route": "regex_extract", "llm_state": llm_state, "current_parsed": current}

    # 4) Skip (no meeting link/intent, no time, or no regex dates)
    reason = DecisionReason.NO_EXPLICIT_TIME if "time" in llm_reason else DecisionReason.NO_REGEX_DATES
    if "meeting link" in llm_reason or "intent" in llm_reason:
        reason = DecisionReason.NO_MEETING_LINK_OR_INTENT
    return {"route": "mark_skipped", "llm_state": llm_state, "decision_reason": reason}


def parse_ics_node(state: SyncState) -> dict:
    """
    Branch: parse ICS attachment into ExtractedEvent.
    """
    current = state.get("current_parsed")
    if not current:
        return {}

    msg_id = current.get("message_id", "?")
    ics = current.get("ics_content")
    msg = _parsed_to_message(current)

    evt = None
    if ics:
        evt = parse_ics_content(ics)
        if evt:
            evt.source_message_id = msg_id
            evt.meeting_url = evt.meeting_url or current.get("meeting_url")

    extracted = list(state.get("extracted_events", []))
    marked = list(state.get("marked_skipped_ids", []))
    errors = list(state.get("errors", []))

    if evt:
        do_create, reason = should_create_event(msg, evt)
        if do_create:
            extracted.append(_event_to_dict(evt))
            _log_message_decision(
                msg_id, msg.subject, bool(ics), msg.meeting_url,
                Decision.PARSE_ICS, DecisionReason.HAS_ICS, evt.title[:40] if evt.title else None,
            )
        else:
            marked.append(msg_id)
            _log_message_decision(
                msg_id, msg.subject, bool(ics), msg.meeting_url,
                Decision.PARSE_ICS, DecisionReason.HAS_ICS, None,
            )
    else:
        marked.append(msg_id)
        _log_message_decision(
            msg_id, msg.subject, bool(ics), msg.meeting_url,
            Decision.PARSE_ICS, DecisionReason.ICS_PARSE_FAILED, None,
        )

    return {"extracted_events": extracted, "marked_skipped_ids": marked, "errors": errors}


def gemini_extract_node(state: SyncState) -> dict:
    """
    Branch: Gemini LLM extraction. Respects MAX_LLM_CALLS and LLM_MIN_INTERVAL_MS.
    Rate limiting is enforced inside _llm_extract (via extract_event_with_gemini).
    """
    current = state.get("current_parsed")
    if not current:
        return {}

    default_tz = state.get("default_timezone", "America/Montreal")
    llm_state = state.get("llm_state") or {}
    msg = _parsed_to_message(current)
    msg_id = msg.message_id

    last_ts = llm_state.get("last_call_ts", 0)
    elapsed_ms = (time.time() - last_ts) * 1000
    if elapsed_ms < LLM_MIN_INTERVAL_MS:
        sleep_s = (LLM_MIN_INTERVAL_MS - elapsed_ms) / 1000.0
        time.sleep(sleep_s)
    llm_state["last_call_ts"] = time.time()

    evt = _llm_extract(msg, default_tz, llm_state=llm_state)

    extracted = list(state.get("extracted_events", []))
    marked = list(state.get("marked_skipped_ids", []))
    errors = list(state.get("errors", []))

    if evt:
        do_create, _ = should_create_event(msg, evt)
        if do_create:
            extracted.append(_event_to_dict(evt))
            _log_message_decision(
                msg_id, msg.subject, bool(msg.ics_content), msg.meeting_url,
                Decision.GEMINI_EXTRACT, DecisionReason.MEETING_URL_AND_TIME_PREFILTER,
                evt.title[:40] if evt.title else None,
            )
        else:
            marked.append(msg_id)
            _log_message_decision(
                msg_id, msg.subject, bool(msg.ics_content), msg.meeting_url,
                Decision.GEMINI_EXTRACT, DecisionReason.LLM_RETURNED_NONE, None,
            )
    else:
        marked.append(msg_id)
        reason = DecisionReason.LLM_RATE_LIMIT_DEFERRED if llm_state.get("deferred_ids") else DecisionReason.LLM_RETURNED_NONE
        _log_message_decision(
            msg_id, msg.subject, bool(msg.ics_content), msg.meeting_url,
            Decision.GEMINI_EXTRACT, reason, None,
        )

    return {
        "extracted_events": extracted,
        "marked_skipped_ids": marked,
        "errors": errors,
        "llm_state": llm_state,
    }


def regex_extract_node(state: SyncState) -> dict:
    """
    Branch: rule-based regex + dateparser extraction.
    """
    current = state.get("current_parsed")
    if not current:
        return {}

    default_tz = state.get("default_timezone", "America/Montreal")
    msg = _parsed_to_message(current)
    msg_id = msg.message_id

    evt = _rule_based_extract(msg, default_tz)

    extracted = list(state.get("extracted_events", []))
    marked = list(state.get("marked_skipped_ids", []))
    errors = list(state.get("errors", []))

    if evt:
        do_create, _ = should_create_event(msg, evt)
        if do_create:
            extracted.append(_event_to_dict(evt))
            _log_message_decision(
                msg_id, msg.subject, bool(msg.ics_content), msg.meeting_url,
                Decision.REGEX_EXTRACT, DecisionReason.REGEX_CAN_EXTRACT,
                evt.title[:40] if evt.title else None,
            )
        else:
            marked.append(msg_id)
            _log_message_decision(
                msg_id, msg.subject, bool(msg.ics_content), msg.meeting_url,
                Decision.REGEX_EXTRACT, DecisionReason.REGEX_CAN_EXTRACT, None,
            )
    else:
        marked.append(msg_id)
        _log_message_decision(
            msg_id, msg.subject, bool(msg.ics_content), msg.meeting_url,
            Decision.REGEX_EXTRACT, DecisionReason.NO_VALID_DATES, None,
        )

    return {"extracted_events": extracted, "marked_skipped_ids": marked, "errors": errors}


def mark_skipped_node(state: SyncState) -> dict:
    """
    Branch: mark message as skipped (no event extracted).
    """
    current = state.get("current_parsed")
    if not current:
        return {}

    msg_id = current.get("message_id", "?")
    reason = state.get("decision_reason", DecisionReason.NO_REGEX_DATES)
    msg = _parsed_to_message(current)
    _log_message_decision(
        msg_id, msg.subject, bool(msg.ics_content), msg.meeting_url,
        Decision.MARK_SKIPPED, reason, None,
    )
    marked = list(state.get("marked_skipped_ids", []))
    marked.append(msg_id)
    return {"marked_skipped_ids": marked}


def _parsed_to_message(p: dict) -> ParsedMessage:
    """Convert parsed dict to ParsedMessage."""
    return ParsedMessage(
        message_id=p["message_id"],
        thread_id=p.get("thread_id", ""),
        subject=p.get("subject", ""),
        from_addr=p.get("from_addr", ""),
        date=p.get("date"),
        snippet=p.get("snippet", ""),
        body_text=p.get("body_text", ""),
        ics_content=p.get("ics_content"),
        meeting_url=p.get("meeting_url"),
    )


def _event_to_dict(evt: ExtractedEvent) -> dict:
    """Convert ExtractedEvent to dict for state."""
    return {
        "title": evt.title,
        "start_datetime": evt.start_datetime,
        "end_datetime": evt.end_datetime,
        "timezone": evt.timezone,
        "location": evt.location,
        "description": evt.description,
        "meeting_url": evt.meeting_url,
        "source_message_id": evt.source_message_id,
        "confidence": evt.confidence,
    }


def after_branch_route(state: SyncState) -> Literal["process_next", "split_batches", "upsert"]:
    """
    Conditional: after a branch completes, where to go next?
    - More in batch_parsed -> process_next_in_batch
    - No more in batch, but remaining_ids non-empty -> split_into_batches
    - All done -> upsert_calendar
    """
    batch = state.get("batch_parsed", [])
    remaining = state.get("remaining_ids", [])

    if batch:
        logger.info("[after_branch] Decision: more messages in batch -> process_next_in_batch")
        return "process_next"
    if remaining:
        logger.info("[after_branch] Decision: batch done, more batches -> split_into_batches")
        return "split_batches"
    logger.info("[after_branch] Decision: all batches done -> upsert_calendar")
    return "upsert"


def route_cond(state: SyncState) -> RouteName:
    """Conditional edge: route to the branch chosen by route_message."""
    return state.get("route", "mark_skipped")


def upsert_calendar_event(state: SyncState) -> dict:
    """
    Create or update calendar events for all extracted_events.
    Idempotent via message_event_map. Skip if dry_run.
    """
    events = state.get("extracted_events", [])
    dry_run = state.get("dry_run", False)
    db_path = state.get("db_path")
    path = Path(db_path) if db_path else DEFAULT_DB_PATH

    logger.info("[upsert_calendar] Entering node: %d events to sync (dry_run=%s)", len(events), dry_run)

    results = []
    errors = list(state.get("errors", []))
    created = 0
    updated = 0

    for evt in events:
        try:
            if dry_run:
                logger.info(
                    "DRY-RUN: would create/update title=%r start=%s end=%s",
                    evt["title"][:40],
                    evt["start_datetime"],
                    evt["end_datetime"],
                )
                results.append({"message_id": evt["source_message_id"], "event_id": "(dry-run)"})
                created += 1
                continue
            source_id = evt["source_message_id"]
            existing = get_event_id(source_id, path)
            start_dt = normalize_dt(evt["start_datetime"], evt.get("timezone", "America/Montreal"))
            end_dt = normalize_dt(evt["end_datetime"], evt.get("timezone", "America/Montreal"))
            event_id = create_or_update_event(
                title=evt["title"],
                start_datetime=start_dt,
                end_datetime=end_dt,
                timezone=evt.get("timezone", "America/Montreal"),
                location=evt.get("location"),
                description=evt.get("description"),
                meeting_url=evt.get("meeting_url"),
                source_message_id=source_id,
                existing_event_id=existing,
            )
            upsert_mapping(source_id, event_id, path)
            results.append({"message_id": source_id, "event_id": event_id})
            decision = "UPDATED" if existing else "CREATED"
            logger.info(
                "[upsert_calendar] message_id=%s title=%r | %s event_id=%s",
                source_id,
                evt["title"][:40],
                decision,
                event_id,
            )
            if existing:
                updated += 1
            else:
                created += 1
        except Exception as e:
            errors.append(f"Upsert {evt.get('source_message_id', '?')}: {e}")

    logger.info("[upsert_calendar] Decision: created=%d updated=%d", created, updated)
    return {
        "synced_results": results,
        "errors": errors,
        "events_created": created,
        "events_updated": updated,
    }


def persist_state(state: SyncState) -> dict:
    """
    Mark processed (for synced + skipped), record run, log final run summary.
    Skip mark_processed when dry_run.
    """
    db_path = state.get("db_path")
    path = Path(db_path) if db_path else DEFAULT_DB_PATH
    dry_run = state.get("dry_run", False)

    if not dry_run:
        for evt in state.get("extracted_events", []):
            mark_processed(evt["source_message_id"], path)
        for msg_id in state.get("marked_skipped_ids", []):
            mark_processed(msg_id, path)

    total_candidates = state.get("total_candidates", 0)
    new_messages = state.get("new_messages", 0)
    events_created = state.get("events_created", 0)
    events_updated = state.get("events_updated", 0)
    events_extracted = len(state.get("extracted_events", []))
    skipped = len(state.get("marked_skipped_ids", []))
    max_llm = state.get("max_llm_calls", MAX_LLM_CALLS_PER_RUN)
    llm_state = state.get("llm_state") or {}
    llm_calls_used = max_llm - llm_state.get("calls_remaining", max_llm)

    record_run(
        total_candidates=total_candidates,
        new_messages=new_messages,
        events_created=events_created,
        events_updated=events_updated,
        db_path=path,
    )

    logger.info(
        "[persist_state] Run summary: total_candidates=%d new_messages=%d parsed=%d "
        "events_extracted=%d created=%d updated=%d skipped=%d llm_calls_used=%d",
        total_candidates,
        new_messages,
        new_messages,
        events_extracted,
        events_created,
        events_updated,
        skipped,
        llm_calls_used,
    )
    return {"last_run": datetime.utcnow().isoformat()}


def split_cond(state: SyncState) -> Literal["parse_batch", "upsert_calendar"]:
    """
    After split_into_batches: if we have a batch, parse it; else go to upsert.
    """
    if state.get("no_more_batches") or not state.get("current_batch_ids"):
        return "upsert_calendar"
    return "parse_batch"


def build_graph(
    gmail_query: str,
    default_timezone: str = "America/Montreal",
    db_path: str | Path | None = None,
    batch_size: int | None = None,
) -> StateGraph:
    """Build and compile the sync graph with batch loop and explicit branching."""
    path = Path(db_path) if db_path else DEFAULT_DB_PATH
    init_db(path)

    builder = StateGraph(SyncState)

    # Nodes
    builder.add_node("fetch_candidates", fetch_candidates)
    builder.add_node("split_into_batches", split_into_batches)
    builder.add_node("parse_batch", parse_batch)
    builder.add_node("process_next_in_batch", process_next_in_batch)
    builder.add_node("route_message", route_message)
    builder.add_node("parse_ics", parse_ics_node)
    builder.add_node("gemini_extract", gemini_extract_node)
    builder.add_node("regex_extract", regex_extract_node)
    builder.add_node("mark_skipped", mark_skipped_node)
    builder.add_node("upsert_calendar", upsert_calendar_event)
    builder.add_node("persist_state", persist_state)

    # Edges: linear start
    builder.set_entry_point("fetch_candidates")
    builder.add_edge("fetch_candidates", "split_into_batches")

    # Conditional: split -> parse_batch (if batch) or upsert (if no more)
    builder.add_conditional_edges("split_into_batches", split_cond)

    builder.add_edge("parse_batch", "process_next_in_batch")

    # Conditional: process_next -> route_message or after_branch (if batch empty)
    # Actually process_next_in_batch can produce empty current_parsed if batch_parsed was empty.
    # In that case we need to go to after_branch logic. Let me add a check: if current_parsed is None
    # and batch_parsed empty, we should go to after_branch. The simplest is: process_next always goes
    # to route_message. If current_parsed is None, route_message will route to mark_skipped which does
    # nothing harmful (marked_skipped_ids append nothing if we don't have msg_id). Actually we'd append
    # "?" - let me handle empty batch. If batch_parsed is empty and we're in process_next, we'd have
    # popped nothing - process_next returns current_parsed=None when batch is empty. So we'd go to
    # route_message with current_parsed=None. Route returns mark_skipped. mark_skipped would append
    # current_parsed["message_id"] -> KeyError. Let me fix mark_skipped to handle None.

    # Safer: add conditional after process_next. If batch_parsed empty and current_parsed None, skip
    # routing and go to after_branch.
    def process_next_cond(state: SyncState) -> str:
        if not state.get("current_parsed") and not state.get("batch_parsed"):
            return "after_branch_dummy"  # We need an "after_branch" node
        return "route_message"

    # We don't have an "after_branch" node - we have conditional edges FROM the branch nodes.
    # So the flow is: process_next -> route_message -> [parse_ics|gemini|regex|skip] -> ???
    # Each branch node needs to connect to a common "continuation" node that decides: process_next,
    # split, or upsert. Let me add an "after_branch" node that just passes through and has the
    # conditional edge.
    builder.add_node("after_branch", lambda s: s)  # No-op, just for routing

    builder.add_edge("parse_batch", "process_next_in_batch")

    def process_next_edge(state: SyncState) -> str:
        if not state.get("current_parsed") and not state.get("batch_parsed"):
            return "after_branch"
        return "route_message"

    builder.add_conditional_edges("process_next_in_batch", process_next_edge)

    # route_message -> conditional to branches
    builder.add_conditional_edges(
        "route_message",
        route_cond,
        {
            "parse_ics": "parse_ics",
            "gemini_extract": "gemini_extract",
            "regex_extract": "regex_extract",
            "mark_skipped": "mark_skipped",
        },
    )

    # All branches -> after_branch
    builder.add_edge("parse_ics", "after_branch")
    builder.add_edge("gemini_extract", "after_branch")
    builder.add_edge("regex_extract", "after_branch")
    builder.add_edge("mark_skipped", "after_branch")

    # after_branch -> conditional: process_next | split | upsert
    builder.add_conditional_edges(
        "after_branch",
        after_branch_route,
        {
            "process_next": "process_next_in_batch",
            "split_batches": "split_into_batches",
            "upsert": "upsert_calendar",
        },
    )

    builder.add_edge("upsert_calendar", "persist_state")
    builder.add_edge("persist_state", END)

    return builder.compile()


def run_sync(
    gmail_query: str,
    default_timezone: str = "America/Montreal",
    db_path: str = "",
    max_llm_calls: int | None = None,
    dry_run: bool = False,
    batch_size: int | None = None,
) -> dict:
    """Run one sync cycle with batch loop and explicit branching."""
    from .config import BATCH_SIZE, MAX_LLM_CALLS_PER_RUN

    graph = build_graph(
        gmail_query=gmail_query,
        default_timezone=default_timezone,
        db_path=db_path,
        batch_size=batch_size or BATCH_SIZE,
    )
    initial: SyncState = {
        "last_run": "",
        "messages": [],
        "remaining_ids": [],
        "current_batch_ids": [],
        "batch_parsed": [],
        "current_parsed": None,
        "parsed_messages": [],
        "extracted_events": [],
        "synced_results": [],
        "errors": [],
        "marked_skipped_ids": [],
        "gmail_query": gmail_query,
        "default_timezone": default_timezone,
        "db_path": db_path,
        "max_llm_calls": max_llm_calls if max_llm_calls is not None else MAX_LLM_CALLS_PER_RUN,
        "dry_run": dry_run,
        "batch_size": batch_size or BATCH_SIZE,
        "total_candidates": 0,
        "new_messages": 0,
        "events_created": 0,
        "events_updated": 0,
        "llm_state": {"calls_remaining": max_llm_calls or MAX_LLM_CALLS_PER_RUN, "deferred_ids": [], "stopped": False},
    }
    result = graph.invoke(initial)
    return result

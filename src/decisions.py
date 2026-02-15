"""
Explicit branching: Decision and DecisionReason for the extract pipeline.
Used by route_message and extraction stages for consistent logging and observability.
"""
from __future__ import annotations

from enum import Enum
from typing import NamedTuple


class Decision(str, Enum):
    """Which extraction path was chosen for a message."""

    PARSE_ICS = "parse_ics"
    GEMINI_EXTRACT = "gemini_extract"
    REGEX_EXTRACT = "regex_extract"
    MARK_SKIPPED = "mark_skipped"


class DecisionReason(str, Enum):
    """Human-readable reason for the decision (and for skip)."""

    HAS_ICS = "has_ics"
    MEETING_URL_AND_TIME_PREFILTER = "meeting_url_and_time_prefilter"
    LLM_BUDGET_EXHAUSTED = "llm_budget_exhausted"
    PREFER_REGEX_BEFORE_LLM = "prefer_regex_before_llm"
    REGEX_CAN_EXTRACT = "regex_can_extract"
    NO_MEETING_LINK_OR_INTENT = "no_meeting_link_or_scheduling_intent"
    NO_EXPLICIT_TIME = "no_explicit_time_or_relative_phrase"
    NO_REGEX_DATES = "no_regex_dates"
    ICS_PARSE_FAILED = "ics_parse_failed"
    LLM_LIMIT_REACHED = "llm_limit_reached"
    LLM_RATE_LIMIT_DEFERRED = "llm_rate_limit_deferred"
    GEMINI_UNAVAILABLE_OR_NOT_EVENT = "gemini_unavailable_or_is_event_false"
    LLM_RETURNED_NONE = "llm_returned_none_or_sanity_failed"
    NO_VALID_DATES = "no_valid_dates_regex_dateparser"


class ExtractionDecision(NamedTuple):
    """Result of routing: which path to take and why."""

    decision: Decision
    reason: DecisionReason

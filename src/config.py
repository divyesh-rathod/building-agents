"""
Configuration for Gmail-Calendar sync agent.
Read env vars with defaults; GEMINI_API_KEY required for Gemini.
Loads from .env if present (copy .env.sample to .env and fill in values).
"""
from __future__ import annotations

import os
from pathlib import Path

from dotenv import load_dotenv

# Load .env from project root (before reading any env vars)
_load_env_path = Path(__file__).resolve().parent.parent / ".env"
load_dotenv(_load_env_path)

# Poll interval in seconds (used by daemon)
DEFAULT_POLL_INTERVAL = int(os.environ.get("SYNC_POLL_INTERVAL", "300"))

# Timezone for calendar window and event normalization
TIMEZONE = os.environ.get("TIMEZONE", os.environ.get("DEFAULT_TIMEZONE", "America/Montreal"))

# Calendar sync window: time_min = now - past_days, time_max = now + future_days
CAL_WINDOW_PAST_DAYS = int(os.environ.get("CAL_WINDOW_PAST_DAYS", "10"))
CAL_WINDOW_FUTURE_DAYS = int(os.environ.get("CAL_WINDOW_FUTURE_DAYS", "365"))

# Gmail: newer_than: Nd (configurable); no upper bound
GMAIL_NEWER_THAN_DAYS = int(os.environ.get("GMAIL_NEWER_THAN_DAYS", "30"))
_GMAIL_FILTERS = (
    'filename:ics OR "text/calendar" OR "meet.google.com" OR "zoom.us" OR "teams.microsoft.com"'
)
# Build query from GMAIL_NEWER_THAN_DAYS; allow override via GMAIL_QUERY
DEFAULT_GMAIL_QUERY = os.environ.get(
    "GMAIL_QUERY",
    f"newer_than:{GMAIL_NEWER_THAN_DAYS}d ({_GMAIL_FILTERS})",
).strip()

# Default timezone (alias for TIMEZONE; used by CLI --timezone)
DEFAULT_TIMEZONE = TIMEZONE

# Gemini API
GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY") or os.environ.get("GOOGLE_API_KEY")
GEMINI_MODEL = os.environ.get("GEMINI_MODEL", "gemini-2.0-flash")
MAX_LLM_CALLS_PER_RUN = int(os.environ.get("MAX_LLM_CALLS_PER_RUN", os.environ.get("MAX_LLM_CALLS", "3")))
LLM_MIN_INTERVAL_MS = int(os.environ.get("LLM_MIN_INTERVAL_MS", "350"))

# Batching: process emails in chunks to handle rate limits and large inboxes
BATCH_SIZE = int(os.environ.get("BATCH_SIZE", "5"))

# Paths
PROJECT_ROOT = Path(__file__).resolve().parent.parent
CREDENTIALS_PATH = PROJECT_ROOT / "credentials.json"
TOKEN_PATH = PROJECT_ROOT / "token.json"
DB_PATH = PROJECT_ROOT / "sync_store.db"

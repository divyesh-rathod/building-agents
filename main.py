#!/usr/bin/env python3
"""
Gmail to Google Calendar sync agent (LangGraph).

Usage:
  python main.py --once                    Run one sync cycle
  python main.py --daemon --interval 120   Poll every 120 seconds
  python main.py --show-db                 Print SQLite tables summary
  python main.py --print-candidates        Print message IDs from Gmail search
  python main.py --unprocess <message_id>  Remove from processed, allow reprocessing
  python main.py --clear-db --force        Clear processed_messages, message_event_map, runs
  python main.py --delete-event <event_id> Delete a calendar event by ID
  python main.py --delete-all-events-in-db Delete all events in message_event_map from calendar
"""
from __future__ import annotations

import argparse
import logging
import sys
import time

from src.config import (
    BATCH_SIZE,
    CAL_WINDOW_FUTURE_DAYS,
    CAL_WINDOW_PAST_DAYS,
    DB_PATH,
    DEFAULT_GMAIL_QUERY,
    DEFAULT_POLL_INTERVAL,
    DEFAULT_TIMEZONE,
    GEMINI_API_KEY,
    GEMINI_MODEL,
    LLM_MIN_INTERVAL_MS,
    MAX_LLM_CALLS_PER_RUN,
    TIMEZONE,
)
from src.graph import run_sync
from src.time_utils import compute_calendar_window
from src.gmail_client import search_messages
from src.store import (
    clear_db,
    clear_message_event_map,
    get_all_event_ids,
    init_db,
    show_db,
    unprocess,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Gmail to Calendar sync: ingest meeting/interview emails, create calendar events.",
    )
    parser.add_argument("--once", action="store_true", help="Run one sync cycle and exit.")
    parser.add_argument("--daemon", action="store_true", help="Run continuously, polling at --interval.")
    parser.add_argument(
        "--interval",
        type=int,
        default=DEFAULT_POLL_INTERVAL,
        metavar="SECONDS",
        help="Poll interval in seconds (default: %(default)s).",
    )
    parser.add_argument(
        "--query",
        type=str,
        default=DEFAULT_GMAIL_QUERY,
        help="Gmail search query for meeting emails.",
    )
    parser.add_argument(
        "--timezone",
        type=str,
        default=DEFAULT_TIMEZONE,
        help="Default timezone (default: %(default)s).",
    )
    parser.add_argument(
        "--show-db",
        action="store_true",
        help="Print SQLite tables summary (counts + last 10 rows) and exit.",
    )
    parser.add_argument(
        "--print-candidates",
        action="store_true",
        help="Print message IDs returned by Gmail search and exit.",
    )
    parser.add_argument(
        "--unprocess",
        metavar="MESSAGE_ID",
        dest="unprocess_id",
        help="Remove message_id from processed_messages and message_event_map; allow reprocessing.",
    )
    parser.add_argument(
        "--clear-db",
        action="store_true",
        help="Clear processed_messages, message_event_map, runs. Requires --force.",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Confirmation for --clear-db.",
    )
    parser.add_argument(
        "--delete-event",
        metavar="EVENT_ID",
        dest="delete_event_id",
        help="Delete a calendar event by ID and exit.",
    )
    parser.add_argument(
        "--delete-all-events-in-db",
        action="store_true",
        help="Delete all events in message_event_map from Google Calendar; then clear mapping.",
    )
    parser.add_argument(
        "--max-llm-calls",
        type=int,
        metavar="N",
        default=MAX_LLM_CALLS_PER_RUN,
        help="Max Gemini calls per run (default: %(default)s).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Don't insert/update calendar events; just log decisions.",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        metavar="N",
        default=BATCH_SIZE,
        help="Process emails in batches of N (default: %(default)s). Overrides BATCH_SIZE env.",
    )
    args = parser.parse_args()

    # --delete-event
    if args.delete_event_id:
        from src.calendar_client import delete_event
        try:
            delete_event(args.delete_event_id)
            logger.info("Deleted event %s", args.delete_event_id)
            return 0
        except Exception as e:
            logger.exception("Failed to delete event: %s", e)
            return 1

    # --delete-all-events-in-db
    if args.delete_all_events_in_db:
        from src.calendar_client import delete_event
        init_db(DB_PATH)
        event_ids = get_all_event_ids(DB_PATH)
        logger.info("Deleting %d events from calendar...", len(event_ids))
        for eid in event_ids:
            try:
                delete_event(eid)
            except Exception as e:
                logger.warning("Failed to delete %s: %s", eid, e)
        clear_message_event_map(DB_PATH)
        logger.info("Cleared message_event_map")
        return 0

    # --unprocess
    if args.unprocess_id:
        init_db(DB_PATH)
        try:
            unprocess(args.unprocess_id, DB_PATH)
            logger.info("Unprocessed %s; will reprocess on next run", args.unprocess_id)
            return 0
        except Exception as e:
            logger.exception("Failed to unprocess: %s", e)
            return 1

    # --clear-db
    if args.clear_db:
        init_db(DB_PATH)
        if not args.force:
            logger.error("--clear-db requires --force for confirmation")
            return 1
        try:
            clear_db(force=True, db_path=DB_PATH)
            logger.info("Database cleared")
            return 0
        except Exception as e:
            logger.exception("Failed to clear db: %s", e)
            return 1

    # --show-db
    if args.show_db:
        init_db(DB_PATH)
        print(show_db(DB_PATH))
        return 0

    # --print-candidates
    if args.print_candidates:
        try:
            ids = search_messages(args.query)
            print("Gmail query:", args.query[:100], "...")
            print("Candidates (message IDs):")
            for i, mid in enumerate(ids):
                print(f"  {i+1}. {mid}")
            return 0
        except Exception as e:
            logger.exception("Failed to print candidates: %s", e)
            return 1

    if not args.once and not args.daemon:
        parser.error("Specify --once or --daemon")

    if args.daemon and args.interval < 60:
        logger.warning("Interval < 60s may hit rate limits; consider 120+ seconds")

    max_llm = args.max_llm_calls
    batch_sz = args.batch_size
    time_min, time_max = compute_calendar_window(
        past_days=CAL_WINDOW_PAST_DAYS,
        future_days=CAL_WINDOW_FUTURE_DAYS,
        tz_name=args.timezone or TIMEZONE,
    )
    logger.info(
        "Calendar window: %s → %s (tz=%s)",
        time_min.isoformat(),
        time_max.isoformat(),
        args.timezone or TIMEZONE,
    )
    logger.info("Gmail query: %s", args.query)
    logger.info(
        "Config: GEMINI_API_KEY=%s GEMINI_MODEL=%s MAX_LLM_CALLS=%d LLM_MIN_INTERVAL_MS=%d "
        "BATCH_SIZE=%d dry_run=%s",
        "set" if GEMINI_API_KEY else "NOT SET",
        GEMINI_MODEL,
        max_llm,
        LLM_MIN_INTERVAL_MS,
        batch_sz,
        args.dry_run,
    )

    def do_run():
        try:
            result = run_sync(
                gmail_query=args.query,
                default_timezone=args.timezone,
                db_path=str(DB_PATH),
                max_llm_calls=max_llm,
                dry_run=args.dry_run,
                batch_size=batch_sz,
            )
            errors = result.get("errors", [])
            synced = result.get("synced_results", [])
            if errors:
                for e in errors:
                    logger.error("%s", e)
            if synced:
                logger.info(
                    "Synced %d events (created=%d updated=%d)",
                    len(synced), result.get("events_created", 0), result.get("events_updated", 0),
                )
        except Exception as e:
            logger.exception("Sync failed: %s", e)
            raise

    if args.once:
        do_run()
        return 0

    if args.daemon:
        logger.info("Daemon mode: polling every %d seconds", args.interval)
        while True:
            try:
                do_run()
            except Exception:
                pass
            time.sleep(args.interval)

    return 0


if __name__ == "__main__":
    sys.exit(main())

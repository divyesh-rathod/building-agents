"""
SQLite store for idempotency and run tracking.
Tables: processed_messages, message_event_map, runs.
"""
from __future__ import annotations

import logging
import sqlite3
from datetime import datetime
from pathlib import Path
from typing import Optional

logger = logging.getLogger(__name__)

DEFAULT_DB_PATH = Path(__file__).resolve().parent.parent / "sync_store.db"


def init_db(db_path: Path = DEFAULT_DB_PATH) -> None:
    """Create tables if they don't exist. Migrates from old schema if present."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(str(db_path)) as conn:
        # Migrate from old gmail_calendar_mapping -> message_event_map
        cursor = conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='gmail_calendar_mapping'"
        )
        if cursor.fetchone():
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS message_event_map (
                    message_id TEXT PRIMARY KEY,
                    event_id TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
                """
            )
            conn.execute(
                """
                INSERT OR REPLACE INTO message_event_map (message_id, event_id, updated_at)
                SELECT gmail_message_id, calendar_event_id, updated_at
                FROM gmail_calendar_mapping
                """
            )
            conn.execute("DROP TABLE gmail_calendar_mapping")
            logger.info("Migrated gmail_calendar_mapping -> message_event_map")

        # Migrate processed_messages if it has gmail_message_id (old schema)
        cursor = conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name='processed_messages'"
        )
        if cursor.fetchone():
            cols = [r[1] for r in conn.execute("PRAGMA table_info(processed_messages)").fetchall()]
            if "gmail_message_id" in cols and "message_id" not in cols:
                conn.execute(
                    """
                    CREATE TABLE processed_messages_new (
                        message_id TEXT PRIMARY KEY,
                        processed_at TEXT NOT NULL
                    )
                    """
                )
                conn.execute(
                    """
                    INSERT INTO processed_messages_new (message_id, processed_at)
                    SELECT gmail_message_id, processed_at FROM processed_messages
                    """
                )
                conn.execute("DROP TABLE processed_messages")
                conn.execute("ALTER TABLE processed_messages_new RENAME TO processed_messages")
                logger.info("Migrated processed_messages schema")

        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS processed_messages (
                message_id TEXT PRIMARY KEY,
                processed_at TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS message_event_map (
                message_id TEXT PRIMARY KEY,
                event_id TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS runs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ran_at TEXT NOT NULL,
                total_candidates INT NOT NULL,
                new_messages INT NOT NULL,
                events_created INT NOT NULL,
                events_updated INT NOT NULL
            )
            """
        )
        conn.commit()
    logger.debug("Database initialized at %s", db_path)


def get_event_id(message_id: str, db_path: Path = DEFAULT_DB_PATH) -> Optional[str]:
    """Return calendar event_id if message is already mapped."""
    with sqlite3.connect(str(db_path)) as conn:
        row = conn.execute(
            "SELECT event_id FROM message_event_map WHERE message_id = ?",
            (message_id,),
        ).fetchone()
        return row[0] if row else None


def upsert_mapping(
    message_id: str,
    event_id: str,
    db_path: Path = DEFAULT_DB_PATH,
) -> None:
    """Insert or update the message -> event mapping."""
    now = datetime.utcnow().isoformat()
    with sqlite3.connect(str(db_path)) as conn:
        conn.execute(
            """
            INSERT OR REPLACE INTO message_event_map
            (message_id, event_id, updated_at)
            VALUES (?, ?, ?)
            """,
            (message_id, event_id, now),
        )
        conn.commit()
    logger.debug("Mapped %s -> %s", message_id, event_id)


def save_message_event_map(
    message_id: str,
    event_id: str,
    db_path: Path = DEFAULT_DB_PATH,
) -> None:
    """Alias for upsert_mapping (clear data-layer API)."""
    upsert_mapping(message_id, event_id, db_path)


def mark_processed(message_id: str, db_path: Path = DEFAULT_DB_PATH) -> None:
    """Mark a message as processed (even if no calendar event was created)."""
    now = datetime.utcnow().isoformat()
    with sqlite3.connect(str(db_path)) as conn:
        conn.execute(
            "INSERT OR REPLACE INTO processed_messages (message_id, processed_at) VALUES (?, ?)",
            (message_id, now),
        )
        conn.commit()


def is_processed(message_id: str, db_path: Path = DEFAULT_DB_PATH) -> bool:
    """Check if message was already processed."""
    with sqlite3.connect(str(db_path)) as conn:
        row = conn.execute(
            "SELECT 1 FROM processed_messages WHERE message_id = ?",
            (message_id,),
        ).fetchone()
        return row is not None


def was_processed(message_id: str, db_path: Path = DEFAULT_DB_PATH) -> bool:
    """Alias for is_processed (clear data-layer API)."""
    return is_processed(message_id, db_path)


def record_run(
    total_candidates: int,
    new_messages: int,
    events_created: int,
    events_updated: int,
    db_path: Path = DEFAULT_DB_PATH,
) -> None:
    """Record a sync run with stats."""
    now = datetime.utcnow().isoformat()
    with sqlite3.connect(str(db_path)) as conn:
        conn.execute(
            """
            INSERT INTO runs (ran_at, total_candidates, new_messages, events_created, events_updated)
            VALUES (?, ?, ?, ?, ?)
            """,
            (now, total_candidates, new_messages, events_created, events_updated),
        )
        conn.commit()


def save_run(
    total_candidates: int,
    new_messages: int,
    events_created: int,
    events_updated: int,
    db_path: Path = DEFAULT_DB_PATH,
) -> None:
    """Alias for record_run (clear data-layer API)."""
    record_run(total_candidates, new_messages, events_created, events_updated, db_path)


def unprocess(message_id: str, db_path: Path = DEFAULT_DB_PATH) -> None:
    """Remove message_id from processed_messages and message_event_map (allow reprocessing)."""
    with sqlite3.connect(str(db_path)) as conn:
        conn.execute("DELETE FROM processed_messages WHERE message_id = ?", (message_id,))
        conn.execute("DELETE FROM message_event_map WHERE message_id = ?", (message_id,))
        conn.commit()
    logger.info("Unprocessed message_id=%s", message_id)


def clear_db(force: bool = False, db_path: Path = DEFAULT_DB_PATH) -> None:
    """Clear processed_messages, message_event_map, and runs. Requires force=True."""
    if not force:
        raise ValueError("clear_db requires force=True for confirmation")
    with sqlite3.connect(str(db_path)) as conn:
        conn.execute("DELETE FROM processed_messages")
        conn.execute("DELETE FROM message_event_map")
        conn.execute("DELETE FROM runs")
        conn.commit()
    logger.info("Cleared processed_messages, message_event_map, runs")


def get_all_event_ids(db_path: Path = DEFAULT_DB_PATH) -> list[str]:
    """Return all event_ids from message_event_map (for delete-all-events)."""
    with sqlite3.connect(str(db_path)) as conn:
        rows = conn.execute("SELECT event_id FROM message_event_map").fetchall()
        return [r[0] for r in rows]


def clear_message_event_map(db_path: Path = DEFAULT_DB_PATH) -> None:
    """Clear message_event_map only (after deleting events from calendar)."""
    with sqlite3.connect(str(db_path)) as conn:
        conn.execute("DELETE FROM message_event_map")
        conn.commit()
    logger.info("Cleared message_event_map")


def get_last_run(db_path: Path = DEFAULT_DB_PATH) -> Optional[str]:
    """Get last sync run timestamp from most recent run row."""
    with sqlite3.connect(str(db_path)) as conn:
        row = conn.execute(
            "SELECT ran_at FROM runs ORDER BY id DESC LIMIT 1"
        ).fetchone()
        return row[0] if row else None


def show_db(db_path: Path = DEFAULT_DB_PATH) -> str:
    """
    Print tables summary: counts + last 10 rows per table.
    Returns formatted string for CLI output.
    """
    lines = []
    with sqlite3.connect(str(db_path)) as conn:
        for table in ["processed_messages", "message_event_map", "runs"]:
            count = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            lines.append(f"\n--- {table} (count: {count}) ---")
            order_col = "id" if table == "runs" else "rowid"
            rows = conn.execute(f"SELECT * FROM {table} ORDER BY {order_col} DESC LIMIT 10").fetchall()
            cols = [d[1] for d in conn.execute(f"PRAGMA table_info({table})").fetchall()]
            lines.append(" | ".join(cols))
            for row in rows:
                lines.append(" | ".join(str(c) for c in row))
            if not rows:
                lines.append("(empty)")
    return "\n".join(lines)

"""SQLite WAL connection management, schema setup, and atomic JSON persistence."""

from __future__ import annotations

import json
import os
import sqlite3
import tempfile
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator


class OptimisticRevisionConflict(RuntimeError):
    """Raised when a BEGIN IMMEDIATE CAS write observes a stale revision."""


def utc_now_iso() -> str:
    """Return current UTC timestamp in ISO-8601 Z format."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def load_json_config(path: str | Path) -> dict[str, Any]:
    """Load and validate a UTF-8 JSON configuration file."""
    target = Path(path)
    if not target.is_file():
        raise FileNotFoundError(f"Configuration file missing: {target}")
    with target.open("r", encoding="utf-8") as handle:
        payload = json.load(handle)
    if not isinstance(payload, dict):
        raise ValueError(f"Expected JSON object in {target}, got {type(payload).__name__}")
    return payload


def atomic_write_json(target_path: str | Path, payload: Any) -> Path:
    """Write JSON atomically via same-directory temporary file and os.replace."""
    target = Path(target_path)
    target.parent.mkdir(parents=True, exist_ok=True)
    serialized = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    fd, tmp_name = tempfile.mkstemp(
        prefix=f".{target.stem}_",
        suffix=".tmp",
        dir=str(target.parent),
    )
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(serialized)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, target)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise
    return target


class ReplenWalDatabase:
    """SQLite WAL backing store for contract revisions, priors, and audit ledgers."""

    def __init__(self, db_path: str | Path | None = None) -> None:
        resolved = db_path or os.environ.get("REPLEN_DB_PATH") or "var/darkstore_feats.db"
        self.db_path = Path(resolved)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.initialize_schema()

    def connect(self) -> sqlite3.Connection:
        """Open a SQLite connection configured with WAL mode and foreign keys."""
        conn = sqlite3.connect(str(self.db_path), timeout=10.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA busy_timeout=5000")
        conn.execute("PRAGMA foreign_keys=ON")
        return conn

    @contextmanager
    def immediate_tx(self) -> Iterator[sqlite3.Connection]:
        """Acquire a SQLite BEGIN IMMEDIATE write transaction and commit or roll back."""
        conn = self.connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            yield conn
            conn.execute("COMMIT")
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    @contextmanager
    def read_conn(self) -> Iterator[sqlite3.Connection]:
        """Open a read-only style connection closed deterministically on exit."""
        conn = self.connect()
        try:
            yield conn
        finally:
            conn.close()

    def initialize_schema(self) -> None:
        """Create WAL state tables if absent and seed revision gate row."""
        ddl_statements = (
            """
            CREATE TABLE IF NOT EXISTS contract_revision_gate (
                gate_id INTEGER PRIMARY KEY CHECK (gate_id = 1),
                current_revision INTEGER NOT NULL,
                active_contract_id TEXT NOT NULL,
                active_config_hash TEXT NOT NULL,
                updated_at TEXT NOT NULL
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS replen_contract_versions (
                contract_id TEXT PRIMARY KEY,
                schema_version TEXT NOT NULL,
                revision INTEGER NOT NULL UNIQUE,
                effective_from TEXT NOT NULL,
                effective_to TEXT NOT NULL,
                config_hash TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                status TEXT NOT NULL,
                created_at TEXT NOT NULL
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS replen_contract_events (
                event_seq INTEGER PRIMARY KEY AUTOINCREMENT,
                action TEXT NOT NULL,
                contract_id TEXT NOT NULL,
                from_revision INTEGER NOT NULL,
                to_revision INTEGER NOT NULL,
                config_hash TEXT NOT NULL,
                operator TEXT NOT NULL,
                recorded_at TEXT NOT NULL
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS replen_frame_audit_ledger (
                frame_id TEXT PRIMARY KEY,
                decision_ts TEXT NOT NULL,
                contract_version TEXT NOT NULL,
                config_hash TEXT NOT NULL,
                total_rows INTEGER NOT NULL,
                fallback_rows INTEGER NOT NULL,
                fallback_ratio REAL NOT NULL,
                degradation_counts_json TEXT NOT NULL,
                lineage_json TEXT NOT NULL,
                created_at TEXT NOT NULL
            )
            """,
        )
        with self.immediate_tx() as conn:
            for stmt in ddl_statements:
                conn.execute(stmt)
            row = conn.execute(
                "SELECT gate_id FROM contract_revision_gate WHERE gate_id = 1"
            ).fetchone()
            if row is None:
                conn.execute(
                    """
                    INSERT INTO contract_revision_gate (
                        gate_id, current_revision, active_contract_id,
                        active_config_hash, updated_at
                    ) VALUES (1, 0, '', '', ?)
                    """,
                    (utc_now_iso(),),
                )

    def fetch_wal_mode(self) -> str:
        """Return active SQLite journal_mode pragma for diagnostics."""
        with self.read_conn() as conn:
            row = conn.execute("PRAGMA journal_mode").fetchone()
            return str(row[0]) if row is not None else "unknown"

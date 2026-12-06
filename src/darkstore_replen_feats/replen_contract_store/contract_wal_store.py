"""SQLite WAL contract storage implementing CAS optimistic lock and overlap checks."""

from __future__ import annotations

import json
import sqlite3

from darkstore_replen_feats.core.replen_wal_db import (
    OptimisticRevisionConflict,
    ReplenWalDatabase,
    utc_now_iso,
)
from darkstore_replen_feats.replen_contract_store.contracts import (
    ContractOverlapError,
    ContractPublishRequest,
    ReplenContractVersion,
    compute_contract_hash,
    parse_contract_iso,
)


def windows_overlap_half_open(
    start_a: str,
    end_a: str,
    start_b: str,
    end_b: str,
) -> bool:
    """Return True iff half-open intervals [start_a, end_a) and [start_b, end_b) overlap."""
    a0 = parse_contract_iso(start_a)
    a1 = parse_contract_iso(end_a)
    b0 = parse_contract_iso(start_b)
    b1 = parse_contract_iso(end_b)
    if a1 <= a0:
        raise ValueError(f"Invalid effective window [{start_a}, {end_a})")
    if b1 <= b0:
        raise ValueError(f"Invalid effective window [{start_b}, {end_b})")
    return a0 < b1 and b0 < a1


def _row_to_contract(row: sqlite3.Row) -> ReplenContractVersion:
    payload = json.loads(row["payload_json"])
    return ReplenContractVersion(
        contract_id=str(row["contract_id"]),
        schema_version=str(row["schema_version"]),
        revision=int(row["revision"]),
        effective_from=str(row["effective_from"]),
        effective_to=str(row["effective_to"]),
        config_hash=str(row["config_hash"]),
        velocity_edges=tuple(float(x) for x in payload["velocity_edges"]),
        spoilage_edges=tuple(float(x) for x in payload["spoilage_edges"]),
        shelf_hours_edges=tuple(float(x) for x in payload["shelf_hours_edges"]),
        status=str(row["status"]),
        created_at=str(row["created_at"]),
    )


def row_to_contract_version(row: sqlite3.Row) -> ReplenContractVersion:
    """Public alias to materialise a ReplenContractVersion from a ledger row."""
    return _row_to_contract(row)


def publish_contract_cas(
    db: ReplenWalDatabase,
    req: ContractPublishRequest,
) -> tuple[ReplenContractVersion, int, int]:
    """Insert and activate a new contract version inside a BEGIN IMMEDIATE CAS transaction."""
    start_dt = parse_contract_iso(req.effective_from)
    end_dt = parse_contract_iso(req.effective_to)
    if end_dt <= start_dt:
        raise ValueError(
            f"Contract effective_to ({req.effective_to}) must exceed effective_from ({req.effective_from})"
        )

    config_hash = compute_contract_hash(
        schema_version=req.schema_version,
        velocity_edges=req.velocity_edges,
        spoilage_edges=req.spoilage_edges,
        shelf_hours_edges=req.shelf_hours_edges,
        effective_from=req.effective_from,
        effective_to=req.effective_to,
    )
    now_ts = utc_now_iso()
    payload_json = json.dumps(
        {
            "velocity_edges": list(req.velocity_edges),
            "spoilage_edges": list(req.spoilage_edges),
            "shelf_hours_edges": list(req.shelf_hours_edges),
        },
        sort_keys=True,
    )

    with db.immediate_tx() as conn:
        gate = conn.execute(
            "SELECT current_revision, active_contract_id FROM contract_revision_gate WHERE gate_id = 1"
        ).fetchone()
        if gate is None:
            raise RuntimeError("Missing contract_revision_gate row")
        current_rev = int(gate["current_revision"])
        if req.expected_revision != current_rev:
            raise OptimisticRevisionConflict(
                f"Expected revision {req.expected_revision}, but WAL gate is at {current_rev}"
            )

        existing_rows = conn.execute(
            """
            SELECT contract_id, effective_from, effective_to, status
            FROM replen_contract_versions
            WHERE status IN ('active', 'scheduled')
            """
        ).fetchall()
        for row in existing_rows:
            if row["contract_id"] == req.contract_id:
                raise ValueError(f"Contract ID already exists: {req.contract_id}")
            if windows_overlap_half_open(
                req.effective_from,
                req.effective_to,
                str(row["effective_from"]),
                str(row["effective_to"]),
            ):
                raise ContractOverlapError(
                    f"Window [{req.effective_from}, {req.effective_to}) overlaps "
                    f"{row['contract_id']} [{row['effective_from']}, {row['effective_to']})"
                )

        new_rev = current_rev + 1
        target_status = "active" if req.activate_now else "scheduled"
        if req.activate_now:
            conn.execute(
                "UPDATE replen_contract_versions SET status = 'superseded' WHERE status = 'active'"
            )
        conn.execute(
            """
            INSERT INTO replen_contract_versions (
                contract_id, schema_version, revision, effective_from, effective_to,
                config_hash, payload_json, status, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                req.contract_id,
                req.schema_version.strip().lower(),
                new_rev,
                req.effective_from,
                req.effective_to,
                config_hash,
                payload_json,
                target_status,
                now_ts,
            ),
        )
        if req.activate_now:
            conn.execute(
                """
                UPDATE contract_revision_gate
                SET current_revision = ?, active_contract_id = ?, active_config_hash = ?, updated_at = ?
                WHERE gate_id = 1 AND current_revision = ?
                """,
                (new_rev, req.contract_id, config_hash, now_ts, current_rev),
            )
        else:
            # Scheduling a future version must not leak its bins into online traffic:
            # only the revision counter advances, the active contract binding is untouched.
            conn.execute(
                """
                UPDATE contract_revision_gate
                SET current_revision = ?, updated_at = ?
                WHERE gate_id = 1 AND current_revision = ?
                """,
                (new_rev, now_ts, current_rev),
            )
        conn.execute(
            """
            INSERT INTO replen_contract_events (
                action, contract_id, from_revision, to_revision, config_hash, operator, recorded_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                "upgrade" if req.activate_now else "schedule",
                req.contract_id,
                current_rev,
                new_rev,
                config_hash,
                req.operator,
                now_ts,
            ),
        )
        row = conn.execute(
            "SELECT * FROM replen_contract_versions WHERE contract_id = ?",
            (req.contract_id,),
        ).fetchone()
        return _row_to_contract(row), current_rev, new_rev


def rollback_contract_cas(
    db: ReplenWalDatabase,
    target_contract_id: str,
    expected_revision: int,
    operator: str = "system",
) -> tuple[ReplenContractVersion, int, int]:
    """Reactivate an earlier contract version under BEGIN IMMEDIATE CAS revision check."""
    now_ts = utc_now_iso()
    with db.immediate_tx() as conn:
        gate = conn.execute(
            "SELECT current_revision, active_contract_id FROM contract_revision_gate WHERE gate_id = 1"
        ).fetchone()
        if gate is None:
            raise RuntimeError("Missing contract_revision_gate row")
        current_rev = int(gate["current_revision"])
        if expected_revision != current_rev:
            raise OptimisticRevisionConflict(
                f"Expected revision {expected_revision}, but WAL gate is at {current_rev}"
            )

        target_row = conn.execute(
            "SELECT * FROM replen_contract_versions WHERE contract_id = ?",
            (target_contract_id,),
        ).fetchone()
        if target_row is None:
            raise KeyError(f"Unknown contract_id for rollback: {target_contract_id}")

        new_rev = current_rev + 1
        target_hash = str(target_row["config_hash"])
        conn.execute(
            "UPDATE replen_contract_versions SET status = 'rolled_back' WHERE status = 'active'"
        )
        conn.execute(
            "UPDATE replen_contract_versions SET status = 'active' WHERE contract_id = ?",
            (target_contract_id,),
        )
        conn.execute(
            """
            UPDATE contract_revision_gate
            SET current_revision = ?, active_contract_id = ?, active_config_hash = ?, updated_at = ?
            WHERE gate_id = 1 AND current_revision = ?
            """,
            (new_rev, target_contract_id, target_hash, now_ts, current_rev),
        )
        conn.execute(
            """
            INSERT INTO replen_contract_events (
                action, contract_id, from_revision, to_revision, config_hash, operator, recorded_at
            ) VALUES ('rollback', ?, ?, ?, ?, ?, ?)
            """,
            (target_contract_id, current_rev, new_rev, target_hash, operator, now_ts),
        )
        refreshed = conn.execute(
            "SELECT * FROM replen_contract_versions WHERE contract_id = ?",
            (target_contract_id,),
        ).fetchone()
        return _row_to_contract(refreshed), current_rev, new_rev


def fetch_active_contract(db: ReplenWalDatabase) -> tuple[ReplenContractVersion | None, int]:
    """Read current active contract version and WAL revision number."""
    with db.read_conn() as conn:
        gate = conn.execute(
            "SELECT current_revision, active_contract_id FROM contract_revision_gate WHERE gate_id = 1"
        ).fetchone()
        if gate is None:
            return None, 0
        rev = int(gate["current_revision"])
        cid = str(gate["active_contract_id"])
        if not cid:
            return None, rev
        row = conn.execute(
            "SELECT * FROM replen_contract_versions WHERE contract_id = ?",
            (cid,),
        ).fetchone()
        return (_row_to_contract(row) if row is not None else None), rev

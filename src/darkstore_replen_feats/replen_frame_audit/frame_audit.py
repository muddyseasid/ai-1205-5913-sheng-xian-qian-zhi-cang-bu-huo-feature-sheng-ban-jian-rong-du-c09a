"""Frame audit builder, SQLite WAL ledger persistence, and atomic JSON snapshot writer."""

from __future__ import annotations

import json
from collections import Counter
from pathlib import Path
from typing import Any

from darkstore_replen_feats.core.replen_wal_db import (
    ReplenWalDatabase,
    atomic_write_json,
    utc_now_iso,
)
from darkstore_replen_feats.point_in_time_joiner.contracts import AssembledFeatureFrame
from darkstore_replen_feats.replen_frame_audit.contracts import (
    AuditExportReport,
    FrameAuditRecord,
)


def build_audit_record_from_frame(
    frame: AssembledFeatureFrame,
    expected_config_hash: str,
    max_fallback_ratio_alert: float,
) -> FrameAuditRecord:
    """Compute degradation counts, fallback ratio, and lineage metadata for a frame."""
    total_rows = len(frame.rows)
    fallback_rows = sum(1 for row in frame.rows if row.used_fallback)
    fallback_ratio = (fallback_rows / total_rows) if total_rows > 0 else 0.0

    degr_counter: Counter[str] = Counter()
    prior_tiers: Counter[str] = Counter()
    source_versions: Counter[str] = Counter()
    for row in frame.rows:
        for code in row.degradation_codes:
            degr_counter[code] += 1
        prior_tiers[row.prior_tier] += 1
        source_versions[row.contract_version] += 1

    hash_matched = (
        not expected_config_hash or frame.config_hash == expected_config_hash
    )
    alert_triggered = (fallback_ratio > max_fallback_ratio_alert) or (not hash_matched)
    lineage_summary: dict[str, Any] = {
        "expected_config_hash": expected_config_hash,
        "hash_matched": hash_matched,
        "contract_fingerprint": frame.contract_fingerprint,
        "row_contract_fingerprints": {
            r.config_hash: r.signature_hash() for r in frame.rows
        },
        "prior_tier_counts": dict(sorted(prior_tiers.items())),
        "contract_versions": dict(sorted(source_versions.items())),
        "pit_dropped_future_events": frame.pit_summary.dropped_future_leak_events,
        "quarantined_event_ids": list(frame.pit_summary.quarantined_event_ids),
        "row_signatures": [
            {
                "darkstore_id": r.darkstore_id,
                "sku_id": r.sku_id,
                "row_signature": r.signature_hash(),
                "bin_indices": dict(sorted(r.bin_indices.items())),
                "replen_urgency_score": round(r.replen_urgency_score, 6),
            }
            for r in frame.rows
        ],
    }

    return FrameAuditRecord(
        frame_id=frame.frame_id,
        decision_ts=frame.decision_ts,
        contract_version=frame.contract_version,
        config_hash=frame.config_hash,
        contract_fingerprint=frame.contract_fingerprint,
        total_rows=total_rows,
        fallback_rows=fallback_rows,
        fallback_ratio=fallback_ratio,
        alert_triggered=alert_triggered,
        degradation_counts=dict(sorted(degr_counter.items())),
        lineage_summary=lineage_summary,
        created_at=utc_now_iso(),
    )


def persist_audit_record(db: ReplenWalDatabase, record: FrameAuditRecord) -> None:
    """Upsert a frame audit record inside a BEGIN IMMEDIATE WAL transaction."""
    with db.immediate_tx() as conn:
        conn.execute(
            """
            INSERT INTO replen_frame_audit_ledger (
                frame_id, decision_ts, contract_version, config_hash,
                total_rows, fallback_rows, fallback_ratio,
                degradation_counts_json, lineage_json, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(frame_id) DO UPDATE SET
                decision_ts = excluded.decision_ts,
                contract_version = excluded.contract_version,
                config_hash = excluded.config_hash,
                total_rows = excluded.total_rows,
                fallback_rows = excluded.fallback_rows,
                fallback_ratio = excluded.fallback_ratio,
                degradation_counts_json = excluded.degradation_counts_json,
                lineage_json = excluded.lineage_json,
                created_at = excluded.created_at
            """,
            (
                record.frame_id,
                record.decision_ts,
                record.contract_version,
                record.config_hash,
                record.total_rows,
                record.fallback_rows,
                record.fallback_ratio,
                json.dumps(record.degradation_counts, sort_keys=True),
                json.dumps(
                    {
                        "alert_triggered": record.alert_triggered,
                        "contract_fingerprint": record.contract_fingerprint,
                        "lineage_summary": record.lineage_summary,
                    },
                    sort_keys=True,
                ),
                record.created_at,
            ),
        )


def query_recent_audit_records(
    db: ReplenWalDatabase,
    limit: int = 20,
) -> list[FrameAuditRecord]:
    """Fetch most recent audit records ordered by created_at DESC."""
    bounded = max(1, min(500, int(limit)))
    with db.read_conn() as conn:
        rows = conn.execute(
            """
            SELECT frame_id, decision_ts, contract_version, config_hash,
                   total_rows, fallback_rows, fallback_ratio,
                   degradation_counts_json, lineage_json, created_at
            FROM replen_frame_audit_ledger
            ORDER BY created_at DESC, rowid DESC
            LIMIT ?
            """,
            (bounded,),
        ).fetchall()

    return [_ledger_row_to_record(row) for row in rows]


def _ledger_row_to_record(row: Any) -> FrameAuditRecord:
    """Reconstruct a FrameAuditRecord from a replen_frame_audit_ledger row."""
    degr_counts = json.loads(row["degradation_counts_json"])
    lineage_blob = json.loads(row["lineage_json"])
    lineage_summary = dict(lineage_blob.get("lineage_summary", {}))
    fingerprint = str(
        lineage_blob.get("contract_fingerprint")
        or lineage_summary.get("contract_fingerprint")
        or ""
    )
    return FrameAuditRecord(
        frame_id=str(row["frame_id"]),
        decision_ts=str(row["decision_ts"]),
        contract_version=str(row["contract_version"]),
        config_hash=str(row["config_hash"]),
        contract_fingerprint=fingerprint,
        total_rows=int(row["total_rows"]),
        fallback_rows=int(row["fallback_rows"]),
        fallback_ratio=float(row["fallback_ratio"]),
        alert_triggered=bool(lineage_blob.get("alert_triggered", False)),
        degradation_counts={str(k): int(v) for k, v in degr_counts.items()},
        lineage_summary=lineage_summary,
        created_at=str(row["created_at"]),
    )


def query_audit_records_by_fingerprint(
    db: ReplenWalDatabase,
    contract_fingerprint: str,
    limit: int = 200,
) -> list[FrameAuditRecord]:
    """Return audit records scored under a given contract fingerprint.

    Matches either the recorded top-level fingerprint or one embedded in the lineage blob,
    so frames persisted before the fingerprint column-in-blob rollout are still discoverable.
    """
    bounded = max(1, min(500, int(limit)))
    tokens = (f'"contract_fingerprint": "{contract_fingerprint}"',)
    with db.read_conn() as conn:
        rows = conn.execute(
            """
            SELECT frame_id, decision_ts, contract_version, config_hash,
                   total_rows, fallback_rows, fallback_ratio,
                   degradation_counts_json, lineage_json, created_at
            FROM replen_frame_audit_ledger
            WHERE lineage_json LIKE ?
            ORDER BY created_at DESC, rowid DESC
            LIMIT ?
            """,
            (f"%{tokens[0]}%", bounded),
        ).fetchall()
    records = [_ledger_row_to_record(row) for row in rows]
    return [r for r in records if r.contract_fingerprint == contract_fingerprint]


def write_audit_export_snapshot(
    target_path: str | Path,
    records: list[FrameAuditRecord],
    active_config_hash: str,
) -> AuditExportReport:
    """Atomically export audit records as a deterministic JSON snapshot."""
    exported_at = utc_now_iso()
    payload = {
        "exported_at": exported_at,
        "active_config_hash": active_config_hash,
        "record_count": len(records),
        "records": [rec.to_dict() for rec in records],
    }
    written = atomic_write_json(target_path, payload)
    return AuditExportReport(
        export_path=str(written),
        record_count=len(records),
        active_config_hash=active_config_hash,
        exported_at=exported_at,
    )

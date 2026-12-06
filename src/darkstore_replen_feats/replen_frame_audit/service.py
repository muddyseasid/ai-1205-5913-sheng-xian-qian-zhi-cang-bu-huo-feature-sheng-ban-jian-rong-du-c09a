"""Service facade for frame audit ledger recording, contract hash tracking, and JSON export."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from darkstore_replen_feats.core.replen_wal_db import ReplenWalDatabase
from darkstore_replen_feats.point_in_time_joiner.contracts import AssembledFeatureFrame
from darkstore_replen_feats.replen_frame_audit.contracts import (
    AuditExportReport,
    FrameAuditRecord,
)
from darkstore_replen_feats.replen_frame_audit.frame_audit import (
    build_audit_record_from_frame,
    persist_audit_record,
    query_audit_records_by_fingerprint,
    query_recent_audit_records,
    write_audit_export_snapshot,
)


class ReplenFrameAuditService:
    """Records replenishment feature lineage and exports atomic JSON audit snapshots."""

    def __init__(
        self,
        db: ReplenWalDatabase,
        max_fallback_ratio_alert: float = 0.35,
        active_config_hash: str = "",
    ) -> None:
        self.db = db
        self.max_fallback_ratio_alert = float(max_fallback_ratio_alert)
        self._active_config_hash = active_config_hash
        self._observed_hash_history: list[str] = (
            [active_config_hash] if active_config_hash else []
        )

    @property
    def active_config_hash(self) -> str:
        """Return currently registered active contract config_hash."""
        return self._active_config_hash

    @property
    def observed_hash_history(self) -> tuple[str, ...]:
        """Return chronological config_hash transitions recorded by the audit ledger."""
        return tuple(self._observed_hash_history)

    def bind_active_config_hash(self, config_hash: str) -> None:
        """Update active config_hash when contract store upgrades or rolls back."""
        if not config_hash:
            raise ValueError("config_hash cannot be empty")
        if config_hash != self._active_config_hash:
            self._active_config_hash = config_hash
            self._observed_hash_history.append(config_hash)

    def record_frame(
        self,
        frame: AssembledFeatureFrame,
        expected_config_hash: str | None = None,
    ) -> FrameAuditRecord:
        """Build and persist an audit ledger entry for an assembled feature frame.

        ``expected_config_hash`` lets a historical backfill record itself against the
        contract it was scored under rather than the live active hash; the live assembly
        path leaves it unset so drift against the active contract is still detected.
        """
        effective_expected = (
            self._active_config_hash
            if expected_config_hash is None
            else expected_config_hash
        )
        record = build_audit_record_from_frame(
            frame=frame,
            expected_config_hash=effective_expected,
            max_fallback_ratio_alert=self.max_fallback_ratio_alert,
        )
        persist_audit_record(self.db, record)
        return record

    def list_recent(self, limit: int = 20) -> list[FrameAuditRecord]:
        """Query recent persisted frame audit records."""
        return query_recent_audit_records(self.db, limit=limit)

    def list_by_contract_fingerprint(
        self,
        contract_fingerprint: str,
        limit: int = 200,
    ) -> list[FrameAuditRecord]:
        """Query audit records scored under a specific contract fingerprint."""
        if not contract_fingerprint:
            raise ValueError("contract_fingerprint cannot be empty")
        return query_audit_records_by_fingerprint(
            self.db, contract_fingerprint, limit=limit
        )

    def summarize_health(self, limit: int = 50) -> dict[str, Any]:
        """Compute aggregate fallback ratio and alert counts over recent frames."""
        records = self.list_recent(limit=limit)
        if not records:
            return {
                "frames_audited": 0,
                "avg_fallback_ratio": 0.0,
                "alerts_triggered": 0,
                "active_config_hash": self._active_config_hash,
            }
        total_rows = sum(r.total_rows for r in records)
        total_fb = sum(r.fallback_rows for r in records)
        avg_ratio = (total_fb / total_rows) if total_rows > 0 else 0.0
        alerts = sum(1 for r in records if r.alert_triggered)
        return {
            "frames_audited": len(records),
            "avg_fallback_ratio": round(avg_ratio, 6),
            "alerts_triggered": alerts,
            "active_config_hash": self._active_config_hash,
        }

    def export_snapshot(
        self,
        output_path: str | Path,
        limit: int = 200,
    ) -> AuditExportReport:
        """Atomically export recent audit records to a JSON file."""
        records = self.list_recent(limit=limit)
        return write_audit_export_snapshot(
            target_path=output_path,
            records=records,
            active_config_hash=self._active_config_hash,
        )

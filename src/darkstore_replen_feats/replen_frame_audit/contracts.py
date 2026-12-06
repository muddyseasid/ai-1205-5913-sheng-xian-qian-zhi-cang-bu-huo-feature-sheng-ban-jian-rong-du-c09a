"""Contracts for replenishment feature frame audit records and export summaries."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class FrameAuditRecord:
    """Persisted lineage and degradation summary for an assembled feature frame."""

    frame_id: str
    decision_ts: str
    contract_version: str
    config_hash: str
    total_rows: int
    fallback_rows: int
    fallback_ratio: float
    alert_triggered: bool
    degradation_counts: dict[str, int]
    lineage_summary: dict[str, Any]
    created_at: str
    contract_fingerprint: str = ""

    def to_dict(self) -> dict[str, Any]:
        """Serialize audit record into JSON-compatible dict."""
        return {
            "frame_id": self.frame_id,
            "decision_ts": self.decision_ts,
            "contract_version": self.contract_version,
            "config_hash": self.config_hash,
            "contract_fingerprint": self.contract_fingerprint,
            "total_rows": self.total_rows,
            "fallback_rows": self.fallback_rows,
            "fallback_ratio": round(self.fallback_ratio, 6),
            "alert_triggered": self.alert_triggered,
            "degradation_counts": dict(self.degradation_counts),
            "lineage_summary": dict(self.lineage_summary),
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class AuditExportReport:
    """Result metadata of an atomic JSON audit ledger export."""

    export_path: str
    record_count: int
    active_config_hash: str
    exported_at: str

    def to_dict(self) -> dict[str, Any]:
        """Serialize export report metadata."""
        return {
            "export_path": self.export_path,
            "record_count": self.record_count,
            "active_config_hash": self.active_config_hash,
            "exported_at": self.exported_at,
        }

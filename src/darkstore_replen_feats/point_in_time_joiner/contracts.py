"""Contracts for Point-in-Time replenishment feature rows and assembled frames."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from typing import Any

DEGR_FUTURE_LEAK_DROPPED = "DEGR_FUTURE_LEAK_DROPPED"


@dataclass(frozen=True)
class PitCutoffViolationSummary:
    """Telemetry describing events quarantined for crossing decision_ts."""

    decision_ts: str
    total_candidate_events: int
    accepted_before_cutoff: int
    dropped_future_leak_events: int
    quarantined_event_ids: tuple[str, ...] = field(default_factory=tuple)


@dataclass(frozen=True)
class AssembledFeatureRow:
    """Deterministic feature vector for one (darkstore_id, sku_id) target."""

    darkstore_id: str
    city_region: str
    sku_id: str
    sku_category: str
    temp_zone: str
    contract_version: str
    config_hash: str
    event_count_used: int
    future_events_dropped: int
    used_fallback: bool
    prior_tier: str
    degradation_codes: tuple[str, ...]
    canonical_metrics: dict[str, float]
    zscores: dict[str, float]
    bin_indices: dict[str, int]
    replen_urgency_score: float

    def signature_hash(self) -> str:
        """Compute deterministic content hash to verify batch=1 vs batch=N invariance."""
        body = {
            "darkstore_id": self.darkstore_id,
            "sku_id": self.sku_id,
            "config_hash": self.config_hash,
            "event_count_used": self.event_count_used,
            "used_fallback": self.used_fallback,
            "prior_tier": self.prior_tier,
            "degradation_codes": list(self.degradation_codes),
            "canonical_metrics": {k: round(v, 8) for k, v in sorted(self.canonical_metrics.items())},
            "zscores": {k: round(v, 8) for k, v in sorted(self.zscores.items())},
            "bin_indices": dict(sorted(self.bin_indices.items())),
            "replen_urgency_score": round(self.replen_urgency_score, 8),
        }
        raw = json.dumps(body, sort_keys=True, separators=(",", ":")).encode("utf-8")
        return hashlib.sha256(raw).hexdigest()[:16]

    def to_dict(self) -> dict[str, Any]:
        """Serialize assembled row to JSON-safe dict."""
        return {
            "darkstore_id": self.darkstore_id,
            "city_region": self.city_region,
            "sku_id": self.sku_id,
            "sku_category": self.sku_category,
            "temp_zone": self.temp_zone,
            "contract_version": self.contract_version,
            "config_hash": self.config_hash,
            "event_count_used": self.event_count_used,
            "future_events_dropped": self.future_events_dropped,
            "used_fallback": self.used_fallback,
            "prior_tier": self.prior_tier,
            "degradation_codes": list(self.degradation_codes),
            "canonical_metrics": {k: round(v, 6) for k, v in self.canonical_metrics.items()},
            "zscores": {k: round(v, 6) for k, v in self.zscores.items()},
            "bin_indices": dict(self.bin_indices),
            "replen_urgency_score": round(self.replen_urgency_score, 6),
            "row_signature": self.signature_hash(),
        }


@dataclass(frozen=True)
class AssembledFeatureFrame:
    """Complete replenishment feature frame for a batch of darkstore-SKU targets."""

    frame_id: str
    decision_ts: str
    contract_version: str
    config_hash: str
    rows: tuple[AssembledFeatureRow, ...]
    pit_summary: PitCutoffViolationSummary
    contract_fingerprint: str = ""

    def to_dict(self) -> dict[str, Any]:
        """Serialize assembled frame for audit, CLI, and HTTP responses."""
        return {
            "frame_id": self.frame_id,
            "decision_ts": self.decision_ts,
            "contract_version": self.contract_version,
            "config_hash": self.config_hash,
            "contract_fingerprint": self.contract_fingerprint,
            "total_rows": len(self.rows),
            "fallback_rows": sum(1 for r in self.rows if r.used_fallback),
            "pit_summary": {
                "decision_ts": self.pit_summary.decision_ts,
                "total_candidate_events": self.pit_summary.total_candidate_events,
                "accepted_before_cutoff": self.pit_summary.accepted_before_cutoff,
                "dropped_future_leak_events": self.pit_summary.dropped_future_leak_events,
                "quarantined_event_ids": list(self.pit_summary.quarantined_event_ids),
            },
            "rows": [r.to_dict() for r in self.rows],
        }

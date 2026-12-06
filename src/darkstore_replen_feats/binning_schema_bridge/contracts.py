"""Contracts for cross-version schema column mapping and monotonic binning."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from typing import Mapping

SUPPORTED_VERSIONS: frozenset[str] = frozenset({"v1", "v2", "v3"})
CANONICAL_COLUMNS: tuple[str, ...] = (
    "net_velocity_units_hr",
    "sellable_stock_qty",
    "spoilage_loss_rate",
    "remaining_shelf_hours",
    "price_cents_offset",
)


class ContractBindingError(RuntimeError):
    """Raised when binning bridge receives an invalid or stale config_hash."""


@dataclass(frozen=True)
class MonotonicBinSpec:
    """Strictly increasing bin edge specification for a numeric feature."""

    feature_name: str
    edges: tuple[float, ...]

    def __post_init__(self) -> None:
        if len(self.edges) < 2:
            raise ValueError(f"Bin edges for {self.feature_name} require >= 2 points")
        for idx in range(1, len(self.edges)):
            if self.edges[idx] <= self.edges[idx - 1]:
                raise ValueError(
                    f"Non-monotonic bin edges for {self.feature_name}: {self.edges}"
                )

    def bucket_count(self) -> int:
        """Return total number of buckets including overflow bin."""
        return len(self.edges) + 1


@dataclass(frozen=True)
class ContractBindingSnapshot:
    """Immutable binning and alias snapshot tied to an active config_hash."""

    schema_version: str
    config_hash: str
    velocity_bins: MonotonicBinSpec
    spoilage_bins: MonotonicBinSpec
    shelf_hours_bins: MonotonicBinSpec
    aliases_by_version: Mapping[str, Mapping[str, str]]

    @classmethod
    def compute_hash(
        cls,
        schema_version: str,
        velocity_edges: tuple[float, ...],
        spoilage_edges: tuple[float, ...],
        shelf_hours_edges: tuple[float, ...],
        aliases: Mapping[str, Mapping[str, str]],
    ) -> str:
        """Compute deterministic SHA-256 hash over schema version, bins, and aliases."""
        canonical_payload = {
            "schema_version": schema_version,
            "velocity_edges": list(velocity_edges),
            "spoilage_edges": list(spoilage_edges),
            "shelf_hours_edges": list(shelf_hours_edges),
            "aliases": {
                ver: dict(sorted(mapping.items()))
                for ver, mapping in sorted(aliases.items())
            },
        }
        raw = json.dumps(canonical_payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        return hashlib.sha256(raw).hexdigest()[:16]


@dataclass(frozen=True)
class BridgedMetricRow:
    """Canonicalized feature values and discrete bin indices for a single event."""

    source_version: str
    target_version: str
    config_hash: str
    canonical_metrics: dict[str, float]
    bin_indices: dict[str, int]
    renamed_fields: tuple[str, ...]
    missing_fields: tuple[str, ...]

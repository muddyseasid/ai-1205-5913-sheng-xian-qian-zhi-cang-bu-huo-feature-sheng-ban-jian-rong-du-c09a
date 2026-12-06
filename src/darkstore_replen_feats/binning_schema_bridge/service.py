"""Service facade for cross-version binning compatibility and contract hash binding."""

from __future__ import annotations

from typing import Any, Mapping

from darkstore_replen_feats.binning_schema_bridge.contracts import (
    BridgedMetricRow,
    ContractBindingError,
    ContractBindingSnapshot,
)
from darkstore_replen_feats.binning_schema_bridge.schema_bridge import (
    assign_monotonic_bin,
    build_snapshot_from_config,
    translate_and_bin_metrics,
)


class BinningSchemaBridgeService:
    """Maintains active binning contract snapshot and bridges v1/v2/v3 feature rows."""

    def __init__(
        self,
        initial_version: str = "v3",
        defaults_config: Mapping[str, Any] | None = None,
    ) -> None:
        self._defaults_config = dict(defaults_config or {})
        self._snapshot = build_snapshot_from_config(
            schema_version=initial_version,
            config_dict=self._defaults_config,
        )
        self._binding_history: list[tuple[str, str]] = [
            (self._snapshot.schema_version, self._snapshot.config_hash)
        ]

    @property
    def active_snapshot(self) -> ContractBindingSnapshot:
        """Return currently bound immutable contract snapshot."""
        return self._snapshot

    @property
    def active_config_hash(self) -> str:
        """Return active config_hash string."""
        return self._snapshot.config_hash

    def apply_contract_binding(
        self,
        schema_version: str,
        config_hash: str,
        velocity_edges: tuple[float, ...] | None = None,
        spoilage_edges: tuple[float, ...] | None = None,
        shelf_hours_edges: tuple[float, ...] | None = None,
    ) -> ContractBindingSnapshot:
        """Switch active binning edges and bind new config_hash atomically."""
        override_cfg = dict(self._defaults_config)
        if any(edge is not None for edge in (velocity_edges, spoilage_edges, shelf_hours_edges)):
            bin_defs = dict(override_cfg.get("bin_definitions", {}))
            base = build_snapshot_from_config(schema_version, override_cfg)
            bin_defs[schema_version.strip().lower()] = {
                "velocity_edges": list(velocity_edges or base.velocity_bins.edges),
                "spoilage_edges": list(spoilage_edges or base.spoilage_bins.edges),
                "shelf_hours_edges": list(shelf_hours_edges or base.shelf_hours_bins.edges),
            }
            override_cfg["bin_definitions"] = bin_defs
        new_snap = build_snapshot_from_config(
            schema_version=schema_version,
            config_dict=override_cfg,
            explicit_hash=config_hash,
        )
        self._snapshot = new_snap
        self._binding_history.append((new_snap.schema_version, new_snap.config_hash))
        return new_snap

    def bridge_metrics(
        self,
        raw_metrics: Mapping[str, float],
        source_version: str,
        expected_config_hash: str | None = None,
    ) -> BridgedMetricRow:
        """Bridge raw metrics into canonical v3 schema and enforce active config_hash."""
        if expected_config_hash is not None and expected_config_hash != self._snapshot.config_hash:
            raise ContractBindingError(
                f"Stale config_hash {expected_config_hash!r}; active is {self._snapshot.config_hash!r}"
            )
        return translate_and_bin_metrics(
            raw_metrics=raw_metrics,
            source_version=source_version,
            snapshot=self._snapshot,
        )

    def bin_canonical_vector(
        self,
        canonical_metrics: Mapping[str, float],
        expected_config_hash: str | None = None,
    ) -> dict[str, int]:
        """Compute monotonic bin indices directly on an already canonicalized dict."""
        if expected_config_hash is not None and expected_config_hash != self._snapshot.config_hash:
            raise ContractBindingError(
                f"Stale config_hash {expected_config_hash!r}; active is {self._snapshot.config_hash!r}"
            )
        return {
            "velocity_bin": assign_monotonic_bin(
                float(canonical_metrics.get("net_velocity_units_hr", 0.0)),
                self._snapshot.velocity_bins,
            ),
            "spoilage_bin": assign_monotonic_bin(
                float(canonical_metrics.get("spoilage_loss_rate", 0.0)),
                self._snapshot.spoilage_bins,
            ),
            "shelf_hours_bin": assign_monotonic_bin(
                float(canonical_metrics.get("remaining_shelf_hours", 0.0)),
                self._snapshot.shelf_hours_bins,
            ),
        }

    def binding_audit_trail(self) -> list[dict[str, str]]:
        """Return chronological history of bound (schema_version, config_hash) pairs."""
        return [
            {"schema_version": ver, "config_hash": chash}
            for ver, chash in self._binding_history
        ]

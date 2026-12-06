"""Schema alignment and monotonic binning engine across v1/v2/v3 contracts."""

from __future__ import annotations

from bisect import bisect_right
from typing import Any, Mapping

from darkstore_replen_feats.binning_schema_bridge.contracts import (
    CANONICAL_COLUMNS,
    SUPPORTED_VERSIONS,
    BridgedMetricRow,
    ContractBindingSnapshot,
    MonotonicBinSpec,
)

DEFAULT_ALIASES: dict[str, dict[str, str]] = {
    "v1": {
        "qty_sold_1h": "net_velocity_units_hr",
        "on_hand": "sellable_stock_qty",
        "waste_ratio": "spoilage_loss_rate",
        "shelf_life_h": "remaining_shelf_hours",
        "unit_price_fen": "price_cents_offset",
    },
    "v2": {
        "rolling_unit_velocity": "net_velocity_units_hr",
        "avail_stock": "sellable_stock_qty",
        "shrink_rate": "spoilage_loss_rate",
        "ttl_hours": "remaining_shelf_hours",
        "tag_price_cents": "price_cents_offset",
    },
    "v3": {
        "net_velocity_units_hr": "net_velocity_units_hr",
        "sellable_stock_qty": "sellable_stock_qty",
        "spoilage_loss_rate": "spoilage_loss_rate",
        "remaining_shelf_hours": "remaining_shelf_hours",
        "price_cents_offset": "price_cents_offset",
    },
}

DEFAULT_BIN_EDGES: dict[str, dict[str, tuple[float, ...]]] = {
    "v1": {
        "velocity_edges": (0.0, 4.0, 12.0, 30.0),
        "spoilage_edges": (0.0, 0.03, 0.08, 0.20),
        "shelf_hours_edges": (0.0, 8.0, 24.0, 72.0),
    },
    "v2": {
        "velocity_edges": (0.0, 3.0, 10.0, 24.0, 50.0),
        "spoilage_edges": (0.0, 0.02, 0.06, 0.14, 0.30),
        "shelf_hours_edges": (0.0, 6.0, 18.0, 48.0, 96.0),
    },
    "v3": {
        "velocity_edges": (0.0, 2.5, 8.0, 20.0, 45.0, 90.0),
        "spoilage_edges": (0.0, 0.015, 0.045, 0.10, 0.22, 0.45),
        "shelf_hours_edges": (0.0, 4.0, 12.0, 30.0, 60.0, 120.0),
    },
}


def build_snapshot_from_config(
    schema_version: str,
    config_dict: Mapping[str, Any] | None = None,
    explicit_hash: str | None = None,
) -> ContractBindingSnapshot:
    """Create a validated ContractBindingSnapshot from config or defaults."""
    ver = schema_version.strip().lower()
    if ver not in SUPPORTED_VERSIONS:
        raise ValueError(f"Unsupported contract schema version: {schema_version}")

    bin_defs = (config_dict or {}).get("bin_definitions", {})
    defaults_for_ver = DEFAULT_BIN_EDGES[ver]
    ver_bins = bin_defs.get(ver, defaults_for_ver)
    # Bin definitions may be partial (e.g. only velocity edges supplied at upgrade time):
    # fill any omitted edge set from the schema-version defaults so every snapshot is complete.
    resolved_bins = {
        "velocity_edges": ver_bins.get("velocity_edges", defaults_for_ver["velocity_edges"]),
        "spoilage_edges": ver_bins.get("spoilage_edges", defaults_for_ver["spoilage_edges"]),
        "shelf_hours_edges": ver_bins.get(
            "shelf_hours_edges", defaults_for_ver["shelf_hours_edges"]
        ),
    }
    aliases = (config_dict or {}).get("column_aliases", DEFAULT_ALIASES)
    if aliases is DEFAULT_ALIASES:
        aliases = {k: dict(v) for k, v in DEFAULT_ALIASES.items()}

    vel_edges = tuple(float(x) for x in resolved_bins["velocity_edges"])
    spoil_edges = tuple(float(x) for x in resolved_bins["spoilage_edges"])
    shelf_edges = tuple(float(x) for x in resolved_bins["shelf_hours_edges"])

    computed_hash = ContractBindingSnapshot.compute_hash(
        schema_version=ver,
        velocity_edges=vel_edges,
        spoilage_edges=spoil_edges,
        shelf_hours_edges=shelf_edges,
        aliases=aliases,
    )
    return ContractBindingSnapshot(
        schema_version=ver,
        config_hash=explicit_hash or computed_hash,
        velocity_bins=MonotonicBinSpec("net_velocity_units_hr", vel_edges),
        spoilage_bins=MonotonicBinSpec("spoilage_loss_rate", spoil_edges),
        shelf_hours_bins=MonotonicBinSpec("remaining_shelf_hours", shelf_edges),
        aliases_by_version={
            k: dict(v) for k, v in aliases.items()
        },
    )


def assign_monotonic_bin(value: float, spec: MonotonicBinSpec) -> int:
    """Assign value to a deterministic 0..N monotonic bin index via bisect_right."""
    return bisect_right(spec.edges, value)


def assign_bins_for_snapshot(
    canonical_metrics: Mapping[str, float],
    snapshot: ContractBindingSnapshot,
) -> dict[str, int]:
    """Compute the three canonical bin indices from one immutable contract snapshot."""
    return {
        "velocity_bin": assign_monotonic_bin(
            float(canonical_metrics.get("net_velocity_units_hr", 0.0)),
            snapshot.velocity_bins,
        ),
        "spoilage_bin": assign_monotonic_bin(
            float(canonical_metrics.get("spoilage_loss_rate", 0.0)),
            snapshot.spoilage_bins,
        ),
        "shelf_hours_bin": assign_monotonic_bin(
            float(canonical_metrics.get("remaining_shelf_hours", 0.0)),
            snapshot.shelf_hours_bins,
        ),
    }


def translate_and_bin_metrics(
    raw_metrics: Mapping[str, float],
    source_version: str,
    snapshot: ContractBindingSnapshot,
) -> BridgedMetricRow:
    """Map source_version metric names to canonical v3 names and compute bins."""
    src_ver = source_version.strip().lower()
    if src_ver not in SUPPORTED_VERSIONS:
        raise ValueError(f"Unsupported source event schema_version: {source_version}")

    alias_map = snapshot.aliases_by_version.get(src_ver, DEFAULT_ALIASES[src_ver])
    canonical: dict[str, float] = {}
    renamed: list[str] = []

    for col_name, val in raw_metrics.items():
        if col_name in CANONICAL_COLUMNS:
            canonical[col_name] = float(val)
        elif col_name in alias_map:
            target_col = alias_map[col_name]
            canonical[target_col] = float(val)
            if col_name != target_col:
                renamed.append(f"{col_name}->{target_col}")

    missing = tuple(col for col in CANONICAL_COLUMNS if col not in canonical)
    bin_indices = assign_bins_for_snapshot(canonical, snapshot)

    return BridgedMetricRow(
        source_version=src_ver,
        target_version=snapshot.schema_version,
        config_hash=snapshot.config_hash,
        canonical_metrics=canonical,
        bin_indices=bin_indices,
        renamed_fields=tuple(sorted(renamed)),
        missing_fields=missing,
    )

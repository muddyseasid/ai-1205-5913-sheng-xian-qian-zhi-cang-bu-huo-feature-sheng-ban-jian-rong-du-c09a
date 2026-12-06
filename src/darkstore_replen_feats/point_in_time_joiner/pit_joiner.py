"""Point-in-Time strict cutoff filter and isolated per-entity feature assembly."""

from __future__ import annotations

from datetime import datetime
from typing import Sequence

from darkstore_replen_feats.binning_schema_bridge.contracts import (
    CANONICAL_COLUMNS,
    ContractBindingSnapshot,
)
from darkstore_replen_feats.binning_schema_bridge.service import BinningSchemaBridgeService
from darkstore_replen_feats.outage_baseline_fallback.service import OutageBaselineFallbackService
from darkstore_replen_feats.point_in_time_joiner.contracts import (
    DEGR_FUTURE_LEAK_DROPPED,
    AssembledFeatureRow,
)
from darkstore_replen_feats.sku_velocity_ingest.contracts import (
    DarkstoreHeartbeat,
    ReplenTargetSpec,
    SkuVelocityEvent,
)
from darkstore_replen_feats.welford_scaler_ops.service import WelfordScalerService


def filter_events_before_cutoff(
    events: Sequence[SkuVelocityEvent],
    decision_ts: datetime,
) -> tuple[list[SkuVelocityEvent], list[SkuVelocityEvent]]:
    """Split events into strictly past (event_ts < decision_ts) and future leaks."""
    valid_past: list[SkuVelocityEvent] = []
    future_leaks: list[SkuVelocityEvent] = []
    for ev in events:
        if ev.event_ts < decision_ts:
            valid_past.append(ev)
        else:
            future_leaks.append(ev)
    valid_past.sort(key=lambda item: (item.event_ts, item.event_id))
    return valid_past, future_leaks


def compute_replen_urgency_score(
    canonical_metrics: dict[str, float],
    bin_indices: dict[str, int],
) -> float:
    """Compute deterministic replenishment urgency score in [0.0, 10.0]."""
    velocity = max(0.0, canonical_metrics.get("net_velocity_units_hr", 0.0))
    stock = max(0.0, canonical_metrics.get("sellable_stock_qty", 0.0))
    spoilage = max(0.0, min(1.0, canonical_metrics.get("spoilage_loss_rate", 0.0)))
    shelf_h = max(0.5, canonical_metrics.get("remaining_shelf_hours", 12.0))

    hours_of_cover = stock / max(0.5, velocity)
    cover_pressure = max(0.0, min(5.0, 6.0 - hours_of_cover))
    spoilage_penalty = spoilage * 3.0
    bin_boost = 0.25 * float(bin_indices.get("velocity_bin", 0))
    shelf_urgency = max(0.0, min(2.0, 12.0 / shelf_h))
    raw_score = cover_pressure + bin_boost + shelf_urgency - spoilage_penalty
    return round(max(0.0, min(10.0, raw_score)), 6)


def assemble_isolated_target_row(
    target: ReplenTargetSpec,
    entity_events: Sequence[SkuVelocityEvent],
    decision_ts: datetime,
    heartbeat: DarkstoreHeartbeat | None,
    bridge_service: BinningSchemaBridgeService,
    welford_service: WelfordScalerService,
    fallback_service: OutageBaselineFallbackService,
    snapshot: ContractBindingSnapshot | None = None,
) -> AssembledFeatureRow:
    """Assemble one SKU-store row purely from its own pre-cutoff history (batch-invariant).

    When an ``snapshot`` is supplied every bin index and the row's config_hash/contract
    version are taken from that single immutable contract, never re-read mid-row. This
    is what guarantees one batch cannot mix two contracts when a swap lands concurrently.
    """
    past_events, future_events = filter_events_before_cutoff(entity_events, decision_ts)
    bound_snapshot = snapshot if snapshot is not None else bridge_service.active_snapshot
    active_hash = bound_snapshot.config_hash
    contract_ver = bound_snapshot.schema_version

    bridged_rows = [
        bridge_service.bridge_metrics(
            raw_metrics=ev.metrics,
            source_version=ev.schema_version,
            expected_config_hash=active_hash,
            snapshot=bound_snapshot,
        )
        for ev in past_events
    ]

    observed_summary: dict[str, float] | None = None
    zscores: dict[str, float] = {col: 0.0 for col in CANONICAL_COLUMNS}

    if bridged_rows:
        canonical_dicts = [row.canonical_metrics for row in bridged_rows]
        stats_by_col = welford_service.reduce_feature_rows(
            rows=canonical_dicts,
            feature_names=CANONICAL_COLUMNS,
        )
        observed_summary = {}
        for col in CANONICAL_COLUMNS:
            if col in stats_by_col and stats_by_col[col].moments.count > 0:
                observed_summary[col] = stats_by_col[col].latest_value
                zscores[col] = round(stats_by_col[col].zscore, 6)

    fallback_decision = fallback_service.resolve_for_target(
        target=target,
        observed_metrics=observed_summary,
        heartbeat=heartbeat,
        use_cache=False,
        config_hash_override=active_hash,
    )

    if fallback_decision.used_fallback:
        zscores = {
            col: (0.0 if col in fallback_decision.imputed_fields else zscores.get(col, 0.0))
            for col in CANONICAL_COLUMNS
        }

    final_metrics = dict(fallback_decision.resolved_metrics)
    bin_indices = bridge_service.bin_canonical_vector(
        canonical_metrics=final_metrics,
        expected_config_hash=active_hash,
        snapshot=bound_snapshot,
    )
    codes = list(fallback_decision.degradation_codes)
    if future_events and DEGR_FUTURE_LEAK_DROPPED not in codes:
        codes.append(DEGR_FUTURE_LEAK_DROPPED)

    urgency = compute_replen_urgency_score(final_metrics, bin_indices)
    return AssembledFeatureRow(
        darkstore_id=target.darkstore_id,
        city_region=target.city_region,
        sku_id=target.sku_id,
        sku_category=target.sku_category,
        temp_zone=target.temp_zone,
        contract_version=contract_ver,
        config_hash=active_hash,
        event_count_used=len(past_events),
        future_events_dropped=len(future_events),
        used_fallback=fallback_decision.used_fallback,
        prior_tier=fallback_decision.prior_tier,
        degradation_codes=tuple(codes),
        canonical_metrics=final_metrics,
        zscores=zscores,
        bin_indices=bin_indices,
        replen_urgency_score=urgency,
    )

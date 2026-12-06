"""Hierarchical city-region and temperature-zone prior resolver."""

from __future__ import annotations

from typing import Any, Mapping

from darkstore_replen_feats.outage_baseline_fallback.contracts import (
    DEGR_CONTRACT_STALE,
    DEGR_EMPTY_STREAM,
    DEGR_HEARTBEAT_SILENT,
    DEGR_PARTIAL_IMPUTE,
    LIVE_STREAM,
    PRIOR_METRIC_KEYS,
    FallbackDecision,
    RegionBaselinePrior,
)
from darkstore_replen_feats.sku_velocity_ingest.contracts import (
    DarkstoreHeartbeat,
    ReplenTargetSpec,
)

DEFAULT_GLOBAL_PRIORS: dict[str, dict[str, float]] = {
    "chilled": {
        "net_velocity_units_hr": 12.0,
        "sellable_stock_qty": 32.0,
        "spoilage_loss_rate": 0.035,
        "remaining_shelf_hours": 24.0,
        "price_cents_offset": 101500.0,
    },
    "frozen": {
        "net_velocity_units_hr": 8.0,
        "sellable_stock_qty": 65.0,
        "spoilage_loss_rate": 0.006,
        "remaining_shelf_hours": 96.0,
        "price_cents_offset": 103000.0,
    },
    "ambient": {
        "net_velocity_units_hr": 5.0,
        "sellable_stock_qty": 45.0,
        "spoilage_loss_rate": 0.020,
        "remaining_shelf_hours": 72.0,
        "price_cents_offset": 101000.0,
    },
}


class PriorCatalogIndex:
    """In-memory hierarchical lookup tables for darkstore regional priors."""

    def __init__(self, prior_payload: Mapping[str, Any] | None = None) -> None:
        self.snapshot_id = str((prior_payload or {}).get("prior_snapshot_id", "BUILTIN-PRIOR"))
        self.tier1: dict[tuple[str, str, str], RegionBaselinePrior] = {}
        self.tier2: dict[tuple[str, str], RegionBaselinePrior] = {}
        self.tier3: dict[str, RegionBaselinePrior] = {}
        self._load_priors(prior_payload or {})

    def _extract_metrics(self, row: Mapping[str, Any]) -> dict[str, float]:
        return {
            key: float(row[key])
            for key in PRIOR_METRIC_KEYS
            if key in row
        }

    def _load_priors(self, payload: Mapping[str, Any]) -> None:
        for row in payload.get("city_region_temp_category", ()):
            region = str(row["city_region"]).strip()
            zone = str(row["temp_zone"]).strip().lower()
            cat = str(row["sku_category"]).strip()
            self.tier1[(region, zone, cat)] = RegionBaselinePrior(
                tier="city_region_temp_category",
                city_region=region,
                temp_zone=zone,
                sku_category=cat,
                metrics=self._extract_metrics(row),
                sample_stores=int(row.get("sample_stores", 1)),
            )

        for row in payload.get("city_region_temp", ()):
            region = str(row["city_region"]).strip()
            zone = str(row["temp_zone"]).strip().lower()
            self.tier2[(region, zone)] = RegionBaselinePrior(
                tier="city_region_temp",
                city_region=region,
                temp_zone=zone,
                sku_category="*",
                metrics=self._extract_metrics(row),
                sample_stores=int(row.get("sample_stores", 1)),
            )

        for row in payload.get("global_temp", ()):
            zone = str(row["temp_zone"]).strip().lower()
            self.tier3[zone] = RegionBaselinePrior(
                tier="global_temp",
                city_region="*",
                temp_zone=zone,
                sku_category="*",
                metrics=self._extract_metrics(row),
                sample_stores=int(row.get("sample_stores", 1)),
            )

        for zone, defaults in DEFAULT_GLOBAL_PRIORS.items():
            if zone not in self.tier3:
                self.tier3[zone] = RegionBaselinePrior(
                    tier="global_temp_builtin",
                    city_region="*",
                    temp_zone=zone,
                    sku_category="*",
                    metrics=dict(defaults),
                    sample_stores=100,
                )

    def lookup(self, target: ReplenTargetSpec) -> RegionBaselinePrior:
        """Resolve best-matching baseline prior using strict 3-tier hierarchy."""
        key1 = (target.city_region, target.temp_zone, target.sku_category)
        if key1 in self.tier1:
            return self.tier1[key1]
        key2 = (target.city_region, target.temp_zone)
        if key2 in self.tier2:
            return self.tier2[key2]
        return self.tier3[target.temp_zone]


def resolve_target_with_outage_policy(
    target: ReplenTargetSpec,
    observed_metrics: Mapping[str, float] | None,
    heartbeat: DarkstoreHeartbeat | None,
    prior_index: PriorCatalogIndex,
    max_silence_sec: float,
    active_config_hash: str,
    observed_config_hash: str | None = None,
) -> FallbackDecision:
    """Determine outage status, apply regional baseline fallback, and emit degradation codes."""
    codes: list[str] = []
    lag_sec = heartbeat.lag_seconds if heartbeat is not None else float(max_silence_sec + 1.0)
    hb_silent = (
        heartbeat is None
        or heartbeat.stream_status in {"silent", "offline", "stalled"}
        or heartbeat.lag_seconds > max_silence_sec
    )
    if hb_silent:
        codes.append(DEGR_HEARTBEAT_SILENT)

    stale_contract = (
        observed_config_hash is not None
        and observed_config_hash != active_config_hash
    )
    if stale_contract:
        codes.append(DEGR_CONTRACT_STALE)

    prior = prior_index.lookup(target)
    has_live_metrics = bool(observed_metrics)

    if not has_live_metrics:
        codes.append(DEGR_EMPTY_STREAM)
        return FallbackDecision(
            darkstore_id=target.darkstore_id,
            sku_id=target.sku_id,
            used_fallback=True,
            degradation_codes=tuple(codes),
            prior_tier=prior.tier,
            resolved_metrics=dict(prior.metrics),
            imputed_fields=PRIOR_METRIC_KEYS,
            active_config_hash=active_config_hash,
            heartbeat_lag_seconds=lag_sec,
        )

    merged: dict[str, float] = {}
    imputed: list[str] = []
    for key in PRIOR_METRIC_KEYS:
        if observed_metrics is not None and key in observed_metrics and not hb_silent:
            merged[key] = float(observed_metrics[key])
        elif hb_silent or observed_metrics is None or key not in observed_metrics:
            merged[key] = float(prior.metrics[key])
            imputed.append(key)

    if imputed and not hb_silent:
        codes.append(DEGR_PARTIAL_IMPUTE)
    if not codes:
        codes.append(LIVE_STREAM)

    return FallbackDecision(
        darkstore_id=target.darkstore_id,
        sku_id=target.sku_id,
        used_fallback=bool(imputed) or hb_silent,
        degradation_codes=tuple(codes),
        prior_tier=prior.tier if (imputed or hb_silent) else "live_telemetry",
        resolved_metrics=merged,
        imputed_fields=tuple(imputed),
        active_config_hash=active_config_hash,
        heartbeat_lag_seconds=lag_sec,
    )

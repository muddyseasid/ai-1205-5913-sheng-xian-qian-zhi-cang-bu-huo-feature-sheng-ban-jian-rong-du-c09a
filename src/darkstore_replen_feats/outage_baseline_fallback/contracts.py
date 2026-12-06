"""Contracts for regional baseline priors and outage degradation decisions."""

from __future__ import annotations

from dataclasses import dataclass, field

LIVE_STREAM = "LIVE_STREAM"
DEGR_HEARTBEAT_SILENT = "DEGR_HEARTBEAT_SILENT"
DEGR_EMPTY_STREAM = "DEGR_EMPTY_STREAM"
DEGR_PARTIAL_IMPUTE = "DEGR_PARTIAL_IMPUTE"
DEGR_CONTRACT_STALE = "DEGR_CONTRACT_STALE"

PRIOR_METRIC_KEYS: tuple[str, ...] = (
    "net_velocity_units_hr",
    "sellable_stock_qty",
    "spoilage_loss_rate",
    "remaining_shelf_hours",
    "price_cents_offset",
)


@dataclass(frozen=True)
class RegionBaselinePrior:
    """Regional baseline prior keyed by city_region, temp_zone, and optional sku_category."""

    tier: str
    city_region: str
    temp_zone: str
    sku_category: str
    metrics: dict[str, float]
    sample_stores: int


@dataclass(frozen=True)
class FallbackDecision:
    """Outcome of outage detection and hierarchical prior resolution for one SKU-store target."""

    darkstore_id: str
    sku_id: str
    used_fallback: bool
    degradation_codes: tuple[str, ...]
    prior_tier: str
    resolved_metrics: dict[str, float]
    imputed_fields: tuple[str, ...] = field(default_factory=tuple)
    active_config_hash: str = ""
    heartbeat_lag_seconds: float = 0.0

    def to_dict(self) -> dict[str, object]:
        """Serialize fallback decision for audit and API responses."""
        return {
            "darkstore_id": self.darkstore_id,
            "sku_id": self.sku_id,
            "used_fallback": self.used_fallback,
            "degradation_codes": list(self.degradation_codes),
            "prior_tier": self.prior_tier,
            "imputed_fields": list(self.imputed_fields),
            "active_config_hash": self.active_config_hash,
            "heartbeat_lag_seconds": round(self.heartbeat_lag_seconds, 2),
            "resolved_metrics": {k: round(v, 6) for k, v in self.resolved_metrics.items()},
        }

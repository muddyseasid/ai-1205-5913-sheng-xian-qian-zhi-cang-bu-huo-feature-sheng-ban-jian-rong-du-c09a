"""M4: Darkstore outage detection and city-region / temp-zone baseline fallback."""

from darkstore_replen_feats.outage_baseline_fallback.contracts import (
    DEGR_CONTRACT_STALE,
    DEGR_EMPTY_STREAM,
    DEGR_HEARTBEAT_SILENT,
    DEGR_PARTIAL_IMPUTE,
    LIVE_STREAM,
    FallbackDecision,
    RegionBaselinePrior,
)
from darkstore_replen_feats.outage_baseline_fallback.service import OutageBaselineFallbackService

__all__ = [
    "DEGR_CONTRACT_STALE",
    "DEGR_EMPTY_STREAM",
    "DEGR_HEARTBEAT_SILENT",
    "DEGR_PARTIAL_IMPUTE",
    "FallbackDecision",
    "LIVE_STREAM",
    "OutageBaselineFallbackService",
    "RegionBaselinePrior",
]

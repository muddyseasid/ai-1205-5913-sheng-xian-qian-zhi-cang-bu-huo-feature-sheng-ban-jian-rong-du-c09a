"""M3: Numerically stable Welford online mean/variance reduction and scaling."""

from darkstore_replen_feats.welford_scaler_ops.contracts import (
    DEFAULT_VARIANCE_EPS,
    DEFAULT_ZSCORE_CLIP,
    ScaledFeatureStats,
    WelfordConfig,
    WelfordMoments,
)
from darkstore_replen_feats.welford_scaler_ops.service import WelfordScalerService

__all__ = [
    "DEFAULT_VARIANCE_EPS",
    "DEFAULT_ZSCORE_CLIP",
    "ScaledFeatureStats",
    "WelfordConfig",
    "WelfordMoments",
    "WelfordScalerService",
]

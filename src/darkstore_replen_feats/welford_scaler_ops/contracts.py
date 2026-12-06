"""Contracts for Welford online moment estimation and z-score standardization."""

from __future__ import annotations

from dataclasses import dataclass

DEFAULT_VARIANCE_EPS: float = 1e-6
DEFAULT_ZSCORE_CLIP: float = 4.5


@dataclass(frozen=True)
class WelfordConfig:
    """Numerical guardrails for online variance and z-score computation."""

    variance_eps: float = DEFAULT_VARIANCE_EPS
    zscore_clip_limit: float = DEFAULT_ZSCORE_CLIP
    ddof: int = 0

    def __post_init__(self) -> None:
        if self.variance_eps <= 0.0:
            raise ValueError("variance_eps must be strictly positive")
        if self.zscore_clip_limit <= 0.0:
            raise ValueError("zscore_clip_limit must be strictly positive")
        if self.ddof not in (0, 1):
            raise ValueError("ddof must be 0 (population) or 1 (sample)")


@dataclass(frozen=True)
class WelfordMoments:
    """Immutable snapshot of online count, mean, M2, variance, and clamped std."""

    feature_name: str
    count: int
    mean: float
    m2: float
    variance: float
    stddev: float
    safe_stddev: float
    min_value: float
    max_value: float
    is_constant: bool


@dataclass(frozen=True)
class ScaledFeatureStats:
    """Aggregated online moments plus standardized latest/representative z-score."""

    moments: WelfordMoments
    latest_value: float
    zscore: float
    clipped: bool

    def to_dict(self) -> dict[str, float | int | bool | str]:
        """Serialize moments and standardized score into JSON-compatible dict."""
        return {
            "feature_name": self.moments.feature_name,
            "count": self.moments.count,
            "mean": round(self.moments.mean, 8),
            "variance": round(self.moments.variance, 10),
            "safe_stddev": round(self.moments.safe_stddev, 8),
            "min_value": round(self.moments.min_value, 6),
            "max_value": round(self.moments.max_value, 6),
            "is_constant": self.moments.is_constant,
            "latest_value": round(self.latest_value, 6),
            "zscore": round(self.zscore, 6),
            "clipped": self.clipped,
        }

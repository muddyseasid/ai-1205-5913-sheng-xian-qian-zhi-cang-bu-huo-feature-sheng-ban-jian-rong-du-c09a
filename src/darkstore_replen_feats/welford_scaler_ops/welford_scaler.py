"""Single-pass Welford accumulator with Chan parallel merge and eps floor guard."""

from __future__ import annotations

import math
from typing import Iterable

from darkstore_replen_feats.welford_scaler_ops.contracts import (
    WelfordConfig,
    WelfordMoments,
)


class WelfordAccumulator:
    """Numerically stable single-pass accumulator immune to large constant offsets."""

    def __init__(self, feature_name: str, config: WelfordConfig | None = None) -> None:
        self.feature_name = feature_name
        self.config = config or WelfordConfig()
        self.count: int = 0
        self.mean: float = 0.0
        self.m2: float = 0.0
        self.min_value: float = math.inf
        self.max_value: float = -math.inf
        self.latest_value: float = 0.0

    def update(self, value: float) -> None:
        """Ingest one finite scalar observation via Welford recurrence."""
        x = float(value)
        if not math.isfinite(x):
            raise ValueError(f"Non-finite value for {self.feature_name}: {value}")
        self.count += 1
        delta = x - self.mean
        self.mean += delta / self.count
        delta2 = x - self.mean
        self.m2 += delta * delta2
        if self.m2 < 0.0:
            self.m2 = 0.0
        if x < self.min_value:
            self.min_value = x
        if x > self.max_value:
            self.max_value = x
        self.latest_value = x

    def update_many(self, values: Iterable[float]) -> None:
        """Update accumulator across an iterable of observations."""
        for val in values:
            self.update(val)

    def merge(self, other: WelfordAccumulator) -> WelfordAccumulator:
        """Combine two accumulators using Chan's parallel online variance formula."""
        if self.feature_name != other.feature_name:
            raise ValueError("Cannot merge accumulators for different features")
        merged = WelfordAccumulator(self.feature_name, self.config)
        if self.count == 0:
            merged.count = other.count
            merged.mean = other.mean
            merged.m2 = other.m2
            merged.min_value = other.min_value
            merged.max_value = other.max_value
            merged.latest_value = other.latest_value
            return merged
        if other.count == 0:
            merged.count = self.count
            merged.mean = self.mean
            merged.m2 = self.m2
            merged.min_value = self.min_value
            merged.max_value = self.max_value
            merged.latest_value = self.latest_value
            return merged

        total_n = self.count + other.count
        delta = other.mean - self.mean
        merged.count = total_n
        merged.mean = self.mean + delta * (other.count / total_n)
        merged.m2 = (
            self.m2
            + other.m2
            + (delta * delta) * (self.count * other.count / total_n)
        )
        merged.min_value = min(self.min_value, other.min_value)
        merged.max_value = max(self.max_value, other.max_value)
        merged.latest_value = other.latest_value
        return merged

    def snapshot(self) -> WelfordMoments:
        """Compute immutable WelfordMoments with eps floor protection."""
        if self.count == 0:
            eps_std = math.sqrt(self.config.variance_eps)
            return WelfordMoments(
                feature_name=self.feature_name,
                count=0,
                mean=0.0,
                m2=0.0,
                variance=0.0,
                stddev=0.0,
                safe_stddev=eps_std,
                min_value=0.0,
                max_value=0.0,
                is_constant=True,
            )

        denom = max(1, self.count - self.config.ddof)
        variance = max(0.0, self.m2 / denom) if self.count > self.config.ddof else 0.0
        stddev = math.sqrt(variance)
        eps_floor = math.sqrt(self.config.variance_eps)
        safe_stddev = max(stddev, eps_floor)
        is_constant = variance <= self.config.variance_eps
        return WelfordMoments(
            feature_name=self.feature_name,
            count=self.count,
            mean=self.mean,
            m2=self.m2,
            variance=variance,
            stddev=stddev,
            safe_stddev=safe_stddev,
            min_value=self.min_value,
            max_value=self.max_value,
            is_constant=is_constant,
        )

    def standardize(self, target_value: float | None = None) -> tuple[float, bool]:
        """Compute clipped z-score using eps-protected stddev."""
        moments = self.snapshot()
        if moments.count == 0:
            return (0.0, False)
        val = moments.mean if target_value is None else float(target_value)
        if moments.is_constant and abs(val - moments.mean) <= self.config.variance_eps:
            return (0.0, False)
        raw_z = (val - moments.mean) / moments.safe_stddev
        limit = self.config.zscore_clip_limit
        if raw_z > limit:
            return (limit, True)
        if raw_z < -limit:
            return (-limit, True)
        return (raw_z, False)

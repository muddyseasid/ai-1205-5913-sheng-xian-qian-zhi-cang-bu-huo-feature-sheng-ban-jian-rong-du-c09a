"""Service facade for Welford feature vector moment reduction and z-score scaling."""

from __future__ import annotations

from typing import Mapping, Sequence

from darkstore_replen_feats.welford_scaler_ops.contracts import (
    ScaledFeatureStats,
    WelfordConfig,
    WelfordMoments,
)
from darkstore_replen_feats.welford_scaler_ops.welford_scaler import WelfordAccumulator


class WelfordScalerService:
    """Computes online Welford moments and clipped z-scores across canonical feature streams."""

    def __init__(self, config: WelfordConfig | None = None) -> None:
        self.config = config or WelfordConfig()

    def reduce_series(
        self,
        feature_name: str,
        values: Sequence[float],
        reference_value: float | None = None,
    ) -> ScaledFeatureStats:
        """Reduce a single feature series via Welford and standardize reference_value."""
        acc = WelfordAccumulator(feature_name=feature_name, config=self.config)
        acc.update_many(values)
        moments = acc.snapshot()
        target_val = acc.latest_value if reference_value is None else float(reference_value)
        zscore, clipped = acc.standardize(target_val)
        return ScaledFeatureStats(
            moments=moments,
            latest_value=target_val,
            zscore=zscore,
            clipped=clipped,
        )

    def reduce_feature_rows(
        self,
        rows: Sequence[Mapping[str, float]],
        feature_names: Sequence[str],
    ) -> dict[str, ScaledFeatureStats]:
        """Compute independent Welford statistics per feature across a sequence of metric dicts."""
        accumulators = {
            name: WelfordAccumulator(feature_name=name, config=self.config)
            for name in feature_names
        }
        for row in rows:
            for name in feature_names:
                if name in row:
                    accumulators[name].update(float(row[name]))

        results: dict[str, ScaledFeatureStats] = {}
        for name, acc in accumulators.items():
            moments = acc.snapshot()
            zscore, clipped = acc.standardize(acc.latest_value)
            results[name] = ScaledFeatureStats(
                moments=moments,
                latest_value=acc.latest_value,
                zscore=zscore,
                clipped=clipped,
            )
        return results

    def merge_segment_moments(
        self,
        feature_name: str,
        segment_a: Sequence[float],
        segment_b: Sequence[float],
    ) -> WelfordMoments:
        """Reduce two disjoint segments and merge via Chan's parallel formula."""
        acc_a = WelfordAccumulator(feature_name=feature_name, config=self.config)
        acc_b = WelfordAccumulator(feature_name=feature_name, config=self.config)
        acc_a.update_many(segment_a)
        acc_b.update_many(segment_b)
        return acc_a.merge(acc_b).snapshot()

    def compute_zscore_against_moments(
        self,
        moments: WelfordMoments,
        observed_value: float,
    ) -> float:
        """Standardize an observed value against precomputed WelfordMoments."""
        if moments.count == 0:
            return 0.0
        if moments.is_constant and abs(observed_value - moments.mean) <= self.config.variance_eps:
            return 0.0
        raw_z = (observed_value - moments.mean) / moments.safe_stddev
        limit = self.config.zscore_clip_limit
        return max(-limit, min(limit, raw_z))

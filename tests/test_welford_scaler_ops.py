"""Unit tests for M3: welford_scaler_ops."""

from __future__ import annotations

import math
import unittest

from darkstore_replen_feats.welford_scaler_ops import (
    WelfordConfig,
    WelfordScalerService,
)


class TestWelfordScalerOps(unittest.TestCase):
    """Independent tests for Welford online mean/variance and numerical stability."""

    def setUp(self) -> None:
        self.svc = WelfordScalerService(WelfordConfig(variance_eps=1e-6, zscore_clip_limit=4.5))

    def test_large_constant_offset_stability(self) -> None:
        """Welford avoids catastrophic cancellation on 1e5 + small jitter."""
        offset = 100000.0
        jitter = [1.0, 2.0, 3.0, 4.0, 5.0]
        values = [offset + j for j in jitter]
        stats = self.svc.reduce_series("price_cents_offset", values)
        self.assertAlmostEqual(stats.moments.mean, offset + 3.0, places=9)
        self.assertAlmostEqual(stats.moments.variance, 2.0, places=9)
        self.assertAlmostEqual(stats.moments.stddev, math.sqrt(2.0), places=9)
        self.assertFalse(stats.moments.is_constant)

    def test_zero_variance_constant_stream_eps_guard(self) -> None:
        """constant stream triggers eps floor and returns 0.0 zscore without NaN."""
        stats = self.svc.reduce_series("price_cents_offset", [100000.0, 100000.0, 100000.0])
        self.assertEqual(stats.moments.variance, 0.0)
        self.assertAlmostEqual(stats.moments.safe_stddev, 1e-3, places=9)
        self.assertTrue(stats.moments.is_constant)
        self.assertEqual(stats.zscore, 0.0)
        self.assertFalse(math.isnan(stats.zscore))

    def test_empty_series_safe_defaults(self) -> None:
        """Empty series yields count=0 and zero zscore without ZeroDivisionError."""
        stats = self.svc.reduce_series("net_velocity_units_hr", [])
        self.assertEqual(stats.moments.count, 0)
        self.assertEqual(stats.zscore, 0.0)
        self.assertTrue(stats.moments.is_constant)

    def test_chan_parallel_merge_matches_single_pass(self) -> None:
        """Merging two Welford segments via Chan's formula matches full single-pass reduction."""
        seg_a = [100010.0, 100014.0, 100018.0]
        seg_b = [100022.0, 100026.0, 100030.0]
        merged = self.svc.merge_segment_moments("price_cents_offset", seg_a, seg_b)
        full = self.svc.reduce_series("price_cents_offset", seg_a + seg_b).moments
        self.assertEqual(merged.count, full.count)
        self.assertAlmostEqual(merged.mean, full.mean, places=9)
        self.assertAlmostEqual(merged.variance, full.variance, places=9)

    def test_zscore_clipping_bounds_outliers(self) -> None:
        """Extreme outlier value is clipped to +/- zscore_clip_limit."""
        stats = self.svc.reduce_series(
            "net_velocity_units_hr",
            [10.0, 11.0, 10.5, 9.5, 10.0],
            reference_value=500.0,
        )
        self.assertTrue(stats.clipped)
        self.assertEqual(stats.zscore, 4.5)

    def test_reduce_feature_rows_multi_column(self) -> None:
        """reduce_feature_rows computes independent moments across multiple canonical fields."""
        rows = [
            {"net_velocity_units_hr": 10.0, "spoilage_loss_rate": 0.02},
            {"net_velocity_units_hr": 20.0, "spoilage_loss_rate": 0.04},
        ]
        res = self.svc.reduce_feature_rows(rows, ["net_velocity_units_hr", "spoilage_loss_rate"])
        self.assertAlmostEqual(res["net_velocity_units_hr"].moments.mean, 15.0, places=9)
        self.assertAlmostEqual(res["spoilage_loss_rate"].moments.mean, 0.03, places=9)


if __name__ == "__main__":
    unittest.main()

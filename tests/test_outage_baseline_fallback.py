"""Unit tests for M4: outage_baseline_fallback."""

from __future__ import annotations

import unittest

from darkstore_replen_feats.outage_baseline_fallback import (
    DEGR_CONTRACT_STALE,
    DEGR_EMPTY_STREAM,
    DEGR_HEARTBEAT_SILENT,
    DEGR_PARTIAL_IMPUTE,
    LIVE_STREAM,
    OutageBaselineFallbackService,
)
from darkstore_replen_feats.sku_velocity_ingest import (
    DarkstoreHeartbeat,
    ReplenTargetSpec,
    parse_utc_timestamp,
)


class TestOutageBaselineFallback(unittest.TestCase):
    """Independent tests for darkstore heartbeat outage and regional prior fallback."""

    def setUp(self) -> None:
        self.priors = {
            "prior_snapshot_id": "PRIOR-TEST",
            "city_region_temp_category": [
                {
                    "city_region": "north-beijing",
                    "temp_zone": "chilled",
                    "sku_category": "seafood_chilled",
                    "net_velocity_units_hr": 7.5,
                    "sellable_stock_qty": 19.0,
                    "spoilage_loss_rate": 0.029,
                    "remaining_shelf_hours": 22.0,
                    "price_cents_offset": 106800.0,
                    "sample_stores": 19,
                }
            ],
            "city_region_temp": [
                {
                    "city_region": "north-beijing",
                    "temp_zone": "chilled",
                    "net_velocity_units_hr": 11.2,
                    "sellable_stock_qty": 34.0,
                    "spoilage_loss_rate": 0.032,
                    "remaining_shelf_hours": 26.0,
                    "price_cents_offset": 101800.0,
                    "sample_stores": 35,
                }
            ],
            "global_temp": [
                {
                    "temp_zone": "chilled",
                    "net_velocity_units_hr": 12.0,
                    "sellable_stock_qty": 32.0,
                    "spoilage_loss_rate": 0.035,
                    "remaining_shelf_hours": 24.0,
                    "price_cents_offset": 101500.0,
                    "sample_stores": 180,
                }
            ],
        }
        self.svc = OutageBaselineFallbackService(
            prior_payload=self.priors,
            max_silence_sec=180.0,
            active_config_hash="hash-v3-alpha",
        )

    def test_healthy_live_telemetry_no_fallback(self) -> None:
        """Healthy store with complete metrics passes through without fallback."""
        target = ReplenTargetSpec("DS-BJ-1", "north-beijing", "SKU-1", "seafood_chilled", "chilled")
        hb = DarkstoreHeartbeat(
            "DS-BJ-1",
            "north-beijing",
            parse_utc_timestamp("2026-12-05T09:59:00Z"),
            "healthy",
            60.0,
        )
        metrics = {
            "net_velocity_units_hr": 15.0,
            "sellable_stock_qty": 25.0,
            "spoilage_loss_rate": 0.01,
            "remaining_shelf_hours": 30.0,
            "price_cents_offset": 105000.0,
        }
        res = self.svc.resolve_for_target(target, metrics, hb)
        self.assertFalse(res.used_fallback)
        self.assertEqual(res.degradation_codes, (LIVE_STREAM,))
        self.assertEqual(res.prior_tier, "live_telemetry")

    def test_silent_heartbeat_triggers_tier1_region_category_fallback(self) -> None:
        """Silent darkstore falls back to city_region_temp_category tier and logs DEGR_HEARTBEAT_SILENT."""
        target = ReplenTargetSpec("DS-BJ-CY-04", "north-beijing", "SKU-SALMON", "seafood_chilled", "chilled")
        hb = DarkstoreHeartbeat(
            "DS-BJ-CY-04",
            "north-beijing",
            parse_utc_timestamp("2026-12-05T09:40:00Z"),
            "silent",
            1200.0,
        )
        res = self.svc.resolve_for_target(target, None, hb)
        self.assertTrue(res.used_fallback)
        self.assertEqual(res.prior_tier, "city_region_temp_category")
        self.assertIn(DEGR_HEARTBEAT_SILENT, res.degradation_codes)
        self.assertIn(DEGR_EMPTY_STREAM, res.degradation_codes)
        self.assertEqual(res.resolved_metrics["net_velocity_units_hr"], 7.5)

    def test_tier2_fallback_when_category_absent(self) -> None:
        """Missing category prior falls back smoothly to city_region_temp tier."""
        target = ReplenTargetSpec("DS-BJ-2", "north-beijing", "SKU-MILK", "dairy_fresh", "chilled")
        res = self.svc.resolve_for_target(target, None, None)
        self.assertTrue(res.used_fallback)
        self.assertEqual(res.prior_tier, "city_region_temp")
        self.assertEqual(res.resolved_metrics["net_velocity_units_hr"], 11.2)

    def test_tier3_global_fallback_for_unknown_city_region(self) -> None:
        """Unknown city_region falls back to global_temp baseline."""
        target = ReplenTargetSpec("DS-CD-1", "west-chengdu", "SKU-X", "berry_chilled", "chilled")
        res = self.svc.resolve_for_target(target, None, None)
        self.assertTrue(res.used_fallback)
        self.assertEqual(res.prior_tier, "global_temp")
        self.assertEqual(res.resolved_metrics["net_velocity_units_hr"], 12.0)

    def test_partial_metric_imputation_with_healthy_heartbeat(self) -> None:
        """Missing individual feature keys are imputed from regional prior with DEGR_PARTIAL_IMPUTE."""
        target = ReplenTargetSpec("DS-BJ-1", "north-beijing", "SKU-1", "seafood_chilled", "chilled")
        hb = DarkstoreHeartbeat(
            "DS-BJ-1",
            "north-beijing",
            parse_utc_timestamp("2026-12-05T09:59:30Z"),
            "healthy",
            30.0,
        )
        res = self.svc.resolve_for_target(target, {"net_velocity_units_hr": 9.0}, hb)
        self.assertTrue(res.used_fallback)
        self.assertIn(DEGR_PARTIAL_IMPUTE, res.degradation_codes)
        self.assertEqual(res.resolved_metrics["net_velocity_units_hr"], 9.0)
        self.assertEqual(res.resolved_metrics["sellable_stock_qty"], 19.0)

    def test_contract_hash_change_invalidates_prior_cache(self) -> None:
        """contract hash transition clears cached decisions and flags stale observations."""
        target = ReplenTargetSpec("DS-BJ-CY-04", "north-beijing", "SKU-SALMON", "seafood_chilled", "chilled")
        self.svc.resolve_for_target(target, None, None, use_cache=True)
        self.assertEqual(self.svc.cache_size, 1)
        changed = self.svc.notify_contract_hash_changed("hash-v3-beta")
        self.assertTrue(changed)
        self.assertEqual(self.svc.cache_size, 0)
        self.assertEqual(self.svc.invalidation_count, 1)
        stale_res = self.svc.resolve_for_target(
            target, None, None, observed_config_hash="hash-v3-alpha"
        )
        self.assertIn(DEGR_CONTRACT_STALE, stale_res.degradation_codes)


if __name__ == "__main__":
    unittest.main()

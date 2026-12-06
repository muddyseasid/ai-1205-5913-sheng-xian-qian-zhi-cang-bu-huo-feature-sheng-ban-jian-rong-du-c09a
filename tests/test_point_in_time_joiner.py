"""Unit tests for M5: point_in_time_joiner."""

from __future__ import annotations

import unittest

from darkstore_replen_feats.binning_schema_bridge import BinningSchemaBridgeService
from darkstore_replen_feats.outage_baseline_fallback import OutageBaselineFallbackService
from darkstore_replen_feats.point_in_time_joiner import (
    DEGR_FUTURE_LEAK_DROPPED,
    PointInTimeJoinerService,
)
from darkstore_replen_feats.sku_velocity_ingest import (
    DarkstoreHeartbeat,
    IngestBatchSummary,
    ReplenTargetSpec,
    SkuVelocityEvent,
    SkuVelocityIngestService,
    WindowBounds,
    parse_utc_timestamp,
)
from darkstore_replen_feats.welford_scaler_ops import WelfordScalerService


class TestPointInTimeJoiner(unittest.TestCase):
    """Independent tests for Point-in-Time cutoff joiner and batching invariance."""

    def setUp(self) -> None:
        self.ingest = SkuVelocityIngestService()
        self.bridge = BinningSchemaBridgeService(initial_version="v3")
        self.welford = WelfordScalerService()
        self.fallback = OutageBaselineFallbackService(
            active_config_hash=self.bridge.active_config_hash
        )
        self.joiner = PointInTimeJoinerService(
            ingest_service=self.ingest,
            bridge_service=self.bridge,
            welford_service=self.welford,
            fallback_service=self.fallback,
        )

    def _make_event(
        self,
        event_id: str,
        store_id: str,
        sku_id: str,
        ts_str: str,
        velocity: float,
        schema_version: str = "v3",
    ) -> SkuVelocityEvent:
        if schema_version == "v1":
            metrics = {
                "qty_sold_1h": velocity,
                "on_hand": 25.0,
                "waste_ratio": 0.03,
                "shelf_life_h": 18.0,
                "unit_price_fen": 100400.0,
            }
        else:
            metrics = {
                "net_velocity_units_hr": velocity,
                "sellable_stock_qty": 25.0,
                "spoilage_loss_rate": 0.03,
                "remaining_shelf_hours": 18.0,
                "price_cents_offset": 100400.0,
            }
        return SkuVelocityEvent(
            event_id=event_id,
            darkstore_id=store_id,
            city_region="east-shanghai",
            sku_id=sku_id,
            sku_category="leafy_veg",
            temp_zone="chilled",
            event_ts=parse_utc_timestamp(ts_str),
            schema_version=schema_version,
            metrics=metrics,
        )

    def test_point_in_time_blocks_future_label_leakage(self) -> None:
        """events at or after decision_ts are quarantined and excluded from features."""
        target = ReplenTargetSpec("DS-SH-1", "east-shanghai", "SKU-LEAF", "leafy_veg", "chilled")
        hb = DarkstoreHeartbeat(
            "DS-SH-1",
            "east-shanghai",
            parse_utc_timestamp("2026-12-05T09:59:00Z"),
            "healthy",
            60.0,
        )
        events = [
            self._make_event("EV-PAST-1", "DS-SH-1", "SKU-LEAF", "2026-12-05T09:10:00Z", 12.0),
            self._make_event("EV-EXACT-CUTOFF", "DS-SH-1", "SKU-LEAF", "2026-12-05T10:00:00Z", 999.0),
            self._make_event("EV-FUTURE-1", "DS-SH-1", "SKU-LEAF", "2026-12-05T10:05:00Z", 888.0),
        ]
        summary = IngestBatchSummary(
            window=WindowBounds(
                parse_utc_timestamp("2026-12-05T09:00:00Z"),
                parse_utc_timestamp("2026-12-05T10:30:00Z"),
            ),
            accepted_events=tuple(events),
            heartbeats={"DS-SH-1": hb},
            targets=(target,),
        )
        frame = self.joiner.assemble_frame(summary, decision_ts_str="2026-12-05T10:00:00Z")
        row = frame.rows[0]
        self.assertEqual(row.event_count_used, 1)
        self.assertEqual(row.future_events_dropped, 2)
        self.assertEqual(row.canonical_metrics["net_velocity_units_hr"], 12.0)
        self.assertIn(DEGR_FUTURE_LEAK_DROPPED, row.degradation_codes)
        self.assertEqual(
            frame.pit_summary.quarantined_event_ids,
            ("EV-EXACT-CUTOFF", "EV-FUTURE-1"),
        )

    def test_batch_1_vs_batch_n_invariance(self) -> None:
        """assembling batch=1 produces bit-for-bit identical signature to batch=N."""
        t1 = ReplenTargetSpec("DS-SH-1", "east-shanghai", "SKU-A", "leafy_veg", "chilled")
        t2 = ReplenTargetSpec("DS-SH-2", "east-shanghai", "SKU-B", "dairy_fresh", "chilled")
        t3 = ReplenTargetSpec("DS-BJ-1", "north-beijing", "SKU-C", "seafood_chilled", "chilled")
        hbs = {
            "DS-SH-1": DarkstoreHeartbeat("DS-SH-1", "east-shanghai", parse_utc_timestamp("2026-12-05T09:59:00Z"), "healthy", 60.0),
            "DS-SH-2": DarkstoreHeartbeat("DS-SH-2", "east-shanghai", parse_utc_timestamp("2026-12-05T09:59:00Z"), "healthy", 60.0),
        }
        events = [
            self._make_event("E1", "DS-SH-1", "SKU-A", "2026-12-05T09:10:00Z", 14.0, "v1"),
            self._make_event("E2", "DS-SH-1", "SKU-A", "2026-12-05T09:40:00Z", 20.0, "v3"),
            self._make_event("E3", "DS-SH-2", "SKU-B", "2026-12-05T09:20:00Z", 55.0, "v3"),
        ]
        summary_n = IngestBatchSummary(
            window=WindowBounds(
                parse_utc_timestamp("2026-12-05T09:00:00Z"),
                parse_utc_timestamp("2026-12-05T10:00:00Z"),
            ),
            accepted_events=tuple(events),
            heartbeats=hbs,
            targets=(t1, t2, t3),
        )
        frame_n = self.joiner.assemble_frame(summary_n, decision_ts_str="2026-12-05T10:00:00Z")
        row_1 = self.joiner.assemble_single_target(
            target=t1,
            entity_events=[events[0], events[1]],
            decision_ts_str="2026-12-05T10:00:00Z",
            heartbeats=hbs,
        )
        self.assertEqual(row_1.signature_hash(), frame_n.rows[0].signature_hash())
        self.assertEqual(row_1.to_dict(), frame_n.rows[0].to_dict())

    def test_mixed_v1_v3_events_for_same_sku(self) -> None:
        """Historical v1 and live v3 events for the same SKU merge cleanly into Welford z-scores."""
        target = ReplenTargetSpec("DS-SH-1", "east-shanghai", "SKU-A", "leafy_veg", "chilled")
        hb = DarkstoreHeartbeat("DS-SH-1", "east-shanghai", parse_utc_timestamp("2026-12-05T09:59:00Z"), "healthy", 60.0)
        events = [
            self._make_event("E-V1", "DS-SH-1", "SKU-A", "2026-12-05T09:15:00Z", 10.0, "v1"),
            self._make_event("E-V3", "DS-SH-1", "SKU-A", "2026-12-05T09:45:00Z", 20.0, "v3"),
        ]
        row = self.joiner.assemble_single_target(target, events, "2026-12-05T10:00:00Z", {"DS-SH-1": hb})
        self.assertFalse(row.used_fallback)
        self.assertEqual(row.event_count_used, 2)
        self.assertEqual(row.canonical_metrics["net_velocity_units_hr"], 20.0)
        self.assertAlmostEqual(row.zscores["net_velocity_units_hr"], 1.0, places=5)

    def test_empty_entity_events_triggers_fallback_row(self) -> None:
        """Target with zero events receives regional baseline fallback inside assembled frame."""
        target = ReplenTargetSpec("DS-SH-1", "east-shanghai", "SKU-MISS", "leafy_veg", "chilled")
        summary = IngestBatchSummary(
            window=WindowBounds(
                parse_utc_timestamp("2026-12-05T09:00:00Z"),
                parse_utc_timestamp("2026-12-05T10:00:00Z"),
            ),
            accepted_events=(),
            heartbeats={},
            targets=(target,),
            is_empty_batch=True,
        )
        frame = self.joiner.assemble_frame(summary, "2026-12-05T10:00:00Z")
        self.assertEqual(len(frame.rows), 1)
        self.assertTrue(frame.rows[0].used_fallback)
        self.assertGreater(frame.rows[0].replen_urgency_score, 0.0)

    def test_urgency_score_bounded_between_0_and_10(self) -> None:
        """Replenishment urgency score remains clamped to [0.0, 10.0] even on extreme stock."""
        target = ReplenTargetSpec("DS-SH-1", "east-shanghai", "SKU-EXT", "leafy_veg", "chilled")
        hb = DarkstoreHeartbeat("DS-SH-1", "east-shanghai", parse_utc_timestamp("2026-12-05T09:59:00Z"), "healthy", 60.0)
        ev = self._make_event("E-EXT", "DS-SH-1", "SKU-EXT", "2026-12-05T09:30:00Z", 100.0, "v3")
        row = self.joiner.assemble_single_target(target, [ev], "2026-12-05T10:00:00Z", {"DS-SH-1": hb})
        self.assertGreaterEqual(row.replen_urgency_score, 0.0)
        self.assertLessEqual(row.replen_urgency_score, 10.0)

    def test_frame_id_deterministic_for_identical_inputs(self) -> None:
        """Assembling identical inputs twice produces identical frame_id and config_hash."""
        target = ReplenTargetSpec("DS-SH-1", "east-shanghai", "SKU-A", "leafy_veg", "chilled")
        summary = IngestBatchSummary(
            window=WindowBounds(
                parse_utc_timestamp("2026-12-05T09:00:00Z"),
                parse_utc_timestamp("2026-12-05T10:00:00Z"),
            ),
            accepted_events=(),
            heartbeats={},
            targets=(target,),
        )
        f1 = self.joiner.assemble_frame(summary, "2026-12-05T10:00:00Z")
        f2 = self.joiner.assemble_frame(summary, "2026-12-05T10:00:00Z")
        self.assertEqual(f1.frame_id, f2.frame_id)
        self.assertEqual(f1.config_hash, f2.config_hash)


if __name__ == "__main__":
    unittest.main()

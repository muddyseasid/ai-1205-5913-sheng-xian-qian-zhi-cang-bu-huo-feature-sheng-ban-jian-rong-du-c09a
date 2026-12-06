"""Unit tests for M1: sku_velocity_ingest."""

from __future__ import annotations

import unittest

from darkstore_replen_feats.sku_velocity_ingest import (
    SkuVelocityIngestService,
    WindowBounds,
    parse_utc_timestamp,
)


class TestSkuVelocityIngest(unittest.TestCase):
    """Independent tests for darkstore SKU velocity stream ingestion."""

    def setUp(self) -> None:
        self.svc = SkuVelocityIngestService(default_window_seconds=3600)

    def test_half_open_window_boundary(self) -> None:
        """start_ts is inclusive and end_ts is strictly exclusive in [start, end)."""
        payload = {
            "window_start": "2026-12-05T09:00:00Z",
            "window_end": "2026-12-05T10:00:00Z",
            "events": [
                {
                    "event_id": "EV-START",
                    "darkstore_id": "DS-SH-PD-01",
                    "city_region": "east-shanghai",
                    "sku_id": "SKU-1",
                    "sku_category": "leafy_veg",
                    "temp_zone": "chilled",
                    "event_ts": "2026-12-05T09:00:00Z",
                    "schema_version": "v3",
                    "metrics": {"net_velocity_units_hr": 12.0},
                },
                {
                    "event_id": "EV-EXACT-END",
                    "darkstore_id": "DS-SH-PD-01",
                    "city_region": "east-shanghai",
                    "sku_id": "SKU-1",
                    "sku_category": "leafy_veg",
                    "temp_zone": "chilled",
                    "event_ts": "2026-12-05T10:00:00Z",
                    "schema_version": "v3",
                    "metrics": {"net_velocity_units_hr": 99.0},
                },
            ],
        }
        summary = self.svc.ingest_payload(payload)
        self.assertEqual([ev.event_id for ev in summary.accepted_events], ["EV-START"])
        self.assertEqual(summary.dropped_outside_window, 1)

    def test_empty_batch_guard(self) -> None:
        """empty event stream returns safe empty summary without ZeroDivisionError."""
        summary = self.svc.ingest_payload(
            {
                "window_start": "2026-12-05T09:00:00Z",
                "window_end": "2026-12-05T10:00:00Z",
                "events": [],
                "targets": [
                    {
                        "darkstore_id": "DS-BJ-CY-04",
                        "city_region": "north-beijing",
                        "sku_id": "SKU-SALMON-512",
                        "sku_category": "seafood_chilled",
                        "temp_zone": "chilled",
                    }
                ],
            }
        )
        self.assertTrue(summary.is_empty_batch)
        self.assertEqual(len(summary.accepted_events), 0)
        self.assertEqual(len(summary.targets), 1)
        self.assertIn("empty_event_stream_received", summary.ingest_warnings)

    def test_deduplicates_identical_event_ids(self) -> None:
        """Duplicate event_id rows within the same batch are dropped deterministically."""
        base_ev = {
            "event_id": "EV-DUP-1",
            "darkstore_id": "DS-SH-PD-01",
            "city_region": "east-shanghai",
            "sku_id": "SKU-2",
            "sku_category": "dairy_fresh",
            "temp_zone": "chilled",
            "event_ts": "2026-12-05T09:15:00Z",
            "schema_version": "v2",
            "metrics": {"rolling_unit_velocity": 8.0},
        }
        summary = self.svc.ingest_payload(
            {
                "window_start": "2026-12-05T09:00:00Z",
                "window_end": "2026-12-05T10:00:00Z",
                "events": [base_ev, dict(base_ev)],
            }
        )
        self.assertEqual(len(summary.accepted_events), 1)
        self.assertEqual(summary.dropped_duplicate_ids, 1)

    def test_rejects_nan_inf_and_invalid_temp_zone(self) -> None:
        """Non-finite metrics and unknown temperature zones are quarantined cleanly."""
        summary = self.svc.ingest_payload(
            {
                "window_start": "2026-12-05T09:00:00Z",
                "window_end": "2026-12-05T10:00:00Z",
                "events": [
                    {
                        "event_id": "EV-BAD-ZONE",
                        "darkstore_id": "DS-1",
                        "city_region": "east-shanghai",
                        "sku_id": "SKU-A",
                        "temp_zone": "plasma",
                        "event_ts": "2026-12-05T09:10:00Z",
                        "metrics": {"net_velocity_units_hr": 5.0},
                    },
                    {
                        "event_id": "EV-NAN",
                        "darkstore_id": "DS-1",
                        "city_region": "east-shanghai",
                        "sku_id": "SKU-A",
                        "temp_zone": "chilled",
                        "event_ts": "2026-12-05T09:12:00Z",
                        "metrics": {"net_velocity_units_hr": float("nan")},
                    },
                ],
            }
        )
        self.assertTrue(summary.is_empty_batch)
        self.assertEqual(summary.dropped_invalid_rows, 2)

    def test_heartbeat_lag_and_clamping_negative_stock(self) -> None:
        """Negative velocity/stock clamp to zero and heartbeat lag is computed accurately."""
        summary = self.svc.ingest_payload(
            {
                "window_start": "2026-12-05T09:00:00Z",
                "window_end": "2026-12-05T10:00:00Z",
                "heartbeats": [
                    {
                        "darkstore_id": "DS-SH-PD-01",
                        "city_region": "east-shanghai",
                        "last_heartbeat_ts": "2026-12-05T09:57:00Z",
                        "stream_status": "healthy",
                    }
                ],
                "events": [
                    {
                        "event_id": "EV-NEG",
                        "darkstore_id": "DS-SH-PD-01",
                        "city_region": "east-shanghai",
                        "sku_id": "SKU-X",
                        "temp_zone": "frozen",
                        "event_ts": "2026-12-05T09:30:00Z",
                        "schema_version": "v3",
                        "metrics": {
                            "net_velocity_units_hr": -4.0,
                            "sellable_stock_qty": -2.0,
                            "spoilage_loss_rate": 1.5,
                        },
                    }
                ],
            }
        )
        ev = summary.accepted_events[0]
        self.assertEqual(ev.metrics["net_velocity_units_hr"], 0.0)
        self.assertEqual(ev.metrics["sellable_stock_qty"], 0.0)
        self.assertEqual(ev.metrics["spoilage_loss_rate"], 1.0)
        lags = self.svc.heartbeat_lag_report(summary.heartbeats)
        self.assertEqual(lags["DS-SH-PD-01"], 180.0)

    def test_invalid_window_bounds_rejected(self) -> None:
        """WindowBounds rejects inverted or zero-length intervals."""
        t0 = parse_utc_timestamp("2026-12-05T10:00:00Z")
        with self.assertRaises(ValueError):
            WindowBounds(start_ts=t0, end_ts=t0)


if __name__ == "__main__":
    unittest.main()

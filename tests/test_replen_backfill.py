"""Tests for M8: historical backfill, contract resolution, and online reconciliation."""

from __future__ import annotations

import json
import tempfile
import threading
import unittest
from pathlib import Path

from darkstore_replen_feats.binning_schema_bridge import (
    BinningSchemaBridgeService,
    ContractBindingError,
    build_snapshot_for_contract,
    compute_contract_fingerprint,
)
from darkstore_replen_feats.core import load_json_config, ReplenWalDatabase
from darkstore_replen_feats.outage_baseline_fallback import OutageBaselineFallbackService
from darkstore_replen_feats.point_in_time_joiner import PointInTimeJoinerService
from darkstore_replen_feats.replen_backfill import (
    ContractResolutionError,
    HistoricalBackfillService,
    HistoricalContractSpec,
    frame_digest,
    frame_row_signatures,
    reconcile_frames,
    resolve_effective_contract,
)
from darkstore_replen_feats.replen_contract_store import (
    ContractPublishRequest,
    ReplenContractStoreService,
)
from darkstore_replen_feats.replen_frame_audit import ReplenFrameAuditService
from darkstore_replen_feats.sku_velocity_ingest import SkuVelocityIngestService
from darkstore_replen_feats.welford_scaler_ops import WelfordScalerService


class TestReplenBackfill(unittest.TestCase):
    """Contract-aware historical re-scoring, scheduling and reconciliation."""

    def setUp(self) -> None:
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.db = ReplenWalDatabase(Path(self.tmp_dir.name) / "backfill_test.db")
        self.bridge = BinningSchemaBridgeService(initial_version="v3")
        self.fallback = OutageBaselineFallbackService(
            active_config_hash=self.bridge.active_config_hash
        )
        self.audit = ReplenFrameAuditService(
            db=self.db, active_config_hash=self.bridge.active_config_hash
        )
        self.store = ReplenContractStoreService(
            db=self.db,
            bridge_service=self.bridge,
            fallback_service=self.fallback,
            audit_service=self.audit,
        )
        self.store.ensure_seeded_default({"default_contract_version": "v3"})
        self.ingest = SkuVelocityIngestService()
        self.pit = PointInTimeJoinerService(
            ingest_service=self.ingest,
            bridge_service=self.bridge,
            welford_service=WelfordScalerService(),
            fallback_service=self.fallback,
        )
        self.backfill = HistoricalBackfillService(
            ingest_service=self.ingest,
            pit_service=self.pit,
            contract_store=self.store,
            bridge_service=self.bridge,
        )
        # Rich multi-store / multi-SKU payload exercising several velocity bins + fallback.
        self.payload = {
            "decision_ts": "2026-12-05T10:00:00Z",
            "window_start": "2026-12-05T09:00:00Z",
            "window_end": "2026-12-05T10:00:00Z",
            "heartbeats": [
                {
                    "darkstore_id": "DS-A",
                    "city_region": "east-shanghai",
                    "last_heartbeat_ts": "2026-12-05T09:59:00Z",
                    "stream_status": "healthy",
                },
                {
                    "darkstore_id": "DS-C",
                    "city_region": "east-shanghai",
                    "last_heartbeat_ts": "2026-12-05T09:59:00Z",
                    "stream_status": "healthy",
                },
            ],
            "events": [
                {
                    "event_id": "E-A1",
                    "darkstore_id": "DS-A",
                    "city_region": "east-shanghai",
                    "sku_id": "SKU-A",
                    "sku_category": "leafy_veg",
                    "temp_zone": "chilled",
                    "event_ts": "2026-12-05T09:30:00Z",
                    "schema_version": "v1",
                    "metrics": {
                        "qty_sold_1h": 6.0,
                        "on_hand": 20.0,
                        "waste_ratio": 0.02,
                        "shelf_life_h": 10.0,
                        "unit_price_fen": 100100.0,
                    },
                },
                {
                    "event_id": "E-C1",
                    "darkstore_id": "DS-C",
                    "city_region": "east-shanghai",
                    "sku_id": "SKU-C",
                    "sku_category": "dairy_fresh",
                    "temp_zone": "chilled",
                    "event_ts": "2026-12-05T09:20:00Z",
                    "schema_version": "v3",
                    "metrics": {
                        "net_velocity_units_hr": 30.0,
                        "sellable_stock_qty": 15.0,
                        "spoilage_loss_rate": 0.07,
                        "remaining_shelf_hours": 20.0,
                        "price_cents_offset": 100900.0,
                    },
                },
                {
                    "event_id": "E-D1",
                    "darkstore_id": "DS-D",
                    "city_region": "north-beijing",
                    "sku_id": "SKU-D",
                    "sku_category": "seafood_chilled",
                    "temp_zone": "chilled",
                    "event_ts": "2026-12-05T09:40:00Z",
                    "schema_version": "v2",
                    "metrics": {
                        "rolling_unit_velocity": 2.0,
                        "avail_stock": 55.0,
                        "shrink_rate": 0.01,
                        "ttl_hours": 60.0,
                        "tag_price_cents": 106800.0,
                    },
                },
            ],
            "targets": [
                {
                    "darkstore_id": "DS-A",
                    "city_region": "east-shanghai",
                    "sku_id": "SKU-A",
                    "sku_category": "leafy_veg",
                    "temp_zone": "chilled",
                },
                {
                    "darkstore_id": "DS-C",
                    "city_region": "east-shanghai",
                    "sku_id": "SKU-C",
                    "sku_category": "dairy_fresh",
                    "temp_zone": "chilled",
                },
            ],
        }

    def tearDown(self) -> None:
        self.tmp_dir.cleanup()

    def _schedule_future(self, activate_now: bool) -> dict[str, object]:
        res = self.store.upgrade_contract(
            ContractPublishRequest(
                contract_id="CTR-FUTURE-V3",
                schema_version="v3",
                effective_from="2026-12-15T00:00:00Z",
                effective_to="2026-12-31T00:00:00Z",
                velocity_edges=(0.0, 6.0, 18.0, 40.0),
                spoilage_edges=(0.0, 0.03, 0.10, 0.25),
                shelf_hours_edges=(0.0, 8.0, 24.0, 60.0),
                expected_revision=1,
                operator="test",
                activate_now=activate_now,
            )
        )
        return res.to_dict()

    def test_resolve_effective_contract_prefers_window_match(self) -> None:
        """A decision time inside the INIT window resolves to revision 1."""
        self._schedule_future(activate_now=False)
        resolution = resolve_effective_contract(self.store, "2026-12-05T10:00:00Z")
        self.assertEqual(resolution.contract.contract_id, "CTR-V3-INIT")
        self.assertTrue(resolution.matched_window)

    def test_resolve_future_scheduled_contract_by_window(self) -> None:
        """A decision time inside the scheduled window resolves to the scheduled version."""
        self._schedule_future(activate_now=False)
        resolution = resolve_effective_contract(self.store, "2026-12-20T10:00:00Z")
        self.assertEqual(resolution.contract.contract_id, "CTR-FUTURE-V3")
        self.assertTrue(resolution.matched_window)

    def test_scheduled_contract_does_not_change_online_bins(self) -> None:
        """Scheduling a future contract leaves the active online binding untouched."""
        online_before = self.pit.assemble_frame(
            self.ingest.ingest_payload(self.payload), "2026-12-05T10:00:00Z"
        )
        scheduled = self._schedule_future(activate_now=False)
        self.assertEqual(scheduled["broadcast_targets"], [])
        self.assertEqual(scheduled["active_contract"]["status"], "scheduled")
        online_after = self.pit.assemble_frame(
            self.ingest.ingest_payload(self.payload), "2026-12-05T10:00:00Z"
        )
        self.assertEqual(online_before.config_hash, online_after.config_hash)
        self.assertEqual(
            frame_row_signatures(online_before), frame_row_signatures(online_after)
        )
        active, _ = self.store.current_state()
        self.assertEqual(active.contract_id, "CTR-V3-INIT")

    def test_scheduled_contract_still_resolves_for_backfill(self) -> None:
        """Backfilling into the scheduled window uses the scheduled bins, not online bins."""
        self._schedule_future(activate_now=False)
        online_frame = self.pit.assemble_frame(
            self.ingest.ingest_payload(self.payload), "2026-12-05T10:00:00Z"
        )
        result = self.backfill.backfill(self.payload, reference_time="2026-12-20T10:00:00Z")
        self.assertEqual(result.resolution.contract.contract_id, "CTR-FUTURE-V3")
        report = reconcile_frames(online_frame, result.frame)
        self.assertFalse(report.bins_match)
        self.assertFalse(report.contracts_identical)
        self.assertTrue(any(r.bins_changed for r in report.rows))
        payload = report.to_dict()
        self.assertTrue(payload["replenishment_order_online"])
        self.assertTrue(payload["replenishment_order_backfill"])
        self.assertTrue(all(r["urgency_rank_online"] >= 1 for r in payload["rows"]))

    def test_backfill_of_old_window_matches_online(self) -> None:
        """Backfilling the current window reproduces online bins and urgency exactly."""
        online_frame = self.pit.assemble_frame(
            self.ingest.ingest_payload(self.payload), "2026-12-05T10:00:00Z"
        )
        result = self.backfill.backfill(self.payload, reference_time="2026-12-05T10:00:00Z")
        self.assertTrue(result.resolution.matched_window)
        self.assertEqual(result.frame.config_hash, online_frame.config_hash)
        report = reconcile_frames(online_frame, result.frame)
        self.assertTrue(report.contracts_identical)
        self.assertTrue(report.bins_match)
        self.assertTrue(report.urgency_match)
        self.assertEqual(
            frame_row_signatures(online_frame), frame_row_signatures(result.frame)
        )
        self.assertEqual(frame_digest(online_frame), frame_digest(result.frame))

    def test_explicit_historical_contract_reproduces_old_bins(self) -> None:
        """An explicit historical edge set produces the old bin indices deterministically."""
        historical = HistoricalContractSpec(
            schema_version="v3",
            velocity_edges=(0.0, 4.0, 12.0, 30.0, 60.0),
            spoilage_edges=(0.0, 0.02, 0.08, 0.20, 0.40),
            shelf_hours_edges=(0.0, 6.0, 18.0, 40.0, 90.0),
        )
        result = self.backfill.backfill(self.payload, historical_contract=historical)
        self.assertEqual(result.resolution.fallback_reason, "explicit_historical_contract")
        # Re-running with the same spec is byte-identical.
        again = self.backfill.backfill(self.payload, historical_contract=historical)
        self.assertEqual(
            frame_row_signatures(result.frame), frame_row_signatures(again.frame)
        )
        self.assertEqual(result.frame.contract_fingerprint, again.frame.contract_fingerprint)

    def test_fingerprint_matches_when_bins_match(self) -> None:
        """The contract fingerprint is deterministic and independent of config_hash."""
        snapshot = self.bridge.active_snapshot
        recomputed = compute_contract_fingerprint(
            schema_version=snapshot.schema_version,
            velocity_edges=snapshot.velocity_bins.edges,
            spoilage_edges=snapshot.spoilage_bins.edges,
            shelf_hours_edges=snapshot.shelf_hours_bins.edges,
        )
        self.assertEqual(recomputed, snapshot.contract_fingerprint())
        # Same bin edges, different effective-window-style config_hash -> same fingerprint.
        alt = build_snapshot_for_contract(
            schema_version="v3",
            config_hash="different-hash-for-same-bins",
            velocity_edges=snapshot.velocity_bins.edges,
            spoilage_edges=snapshot.spoilage_bins.edges,
            shelf_hours_edges=snapshot.shelf_hours_bins.edges,
        )
        self.assertEqual(alt.contract_fingerprint(), snapshot.contract_fingerprint())

    def test_reconcile_reports_replenishment_order_shift(self) -> None:
        """Wider bin edges that flatten the velocity boost reorder replenishment priority."""
        from darkstore_replen_feats.point_in_time_joiner import (
            AssembledFeatureFrame,
            AssembledFeatureRow,
            PitCutoffViolationSummary,
        )

        def make_row(store: str, sku: str, velocity_bin: int, urgency: float):
            return AssembledFeatureRow(
                darkstore_id=store,
                city_region="east-shanghai",
                sku_id=sku,
                sku_category="leafy_veg",
                temp_zone="chilled",
                contract_version="v3",
                config_hash="h",
                event_count_used=1,
                future_events_dropped=0,
                used_fallback=False,
                prior_tier="live_telemetry",
                degradation_codes=("LIVE_STREAM",),
                canonical_metrics={"net_velocity_units_hr": 10.0},
                zscores={"net_velocity_units_hr": 0.0},
                bin_indices={"velocity_bin": velocity_bin},
                replen_urgency_score=urgency,
            )

        pit = PitCutoffViolationSummary("2026-12-05T10:00:00Z", 2, 2, 0)
        online = AssembledFeatureFrame(
            frame_id="F1",
            decision_ts="2026-12-05T10:00:00Z",
            contract_version="v3",
            config_hash="h-on",
            rows=(make_row("DS-A", "SKU-A", 4, 3.0), make_row("DS-B", "SKU-B", 1, 2.0)),
            pit_summary=pit,
            contract_fingerprint="fp-on",
        )
        backfill = AssembledFeatureFrame(
            frame_id="F2",
            decision_ts="2026-12-05T10:00:00Z",
            contract_version="v3",
            config_hash="h-bk",
            rows=(make_row("DS-A", "SKU-A", 1, 1.0), make_row("DS-B", "SKU-B", 1, 2.0)),
            pit_summary=pit,
            contract_fingerprint="fp-bk",
        )
        report = reconcile_frames(online, backfill)
        self.assertTrue(report.to_dict()["order_shifted"])
        self.assertEqual(report.replenishment_order_online[0], "DS-A|SKU-A")
        self.assertEqual(report.replenishment_order_backfill[0], "DS-B|SKU-B")
        shifted = {r.sku_id: r.urgency_rank_shifted for r in report.rows}
        self.assertTrue(shifted["SKU-A"])
        self.assertTrue(shifted["SKU-B"])

        """Same bin edges but a different urgency formula version yields a different fingerprint."""
        edges = dict(
            velocity_edges=self.bridge.active_snapshot.velocity_bins.edges,
            spoilage_edges=self.bridge.active_snapshot.spoilage_bins.edges,
            shelf_hours_edges=self.bridge.active_snapshot.shelf_hours_bins.edges,
        )
        baseline = compute_contract_fingerprint(schema_version="v3", **edges)
        variant = compute_contract_fingerprint(
            schema_version="v3", **edges, urgency_formula_version="replen-urgency-v2"
        )
        self.assertNotEqual(baseline, variant)
        online_frame = self.pit.assemble_frame(
            self.ingest.ingest_payload(self.payload), "2026-12-05T10:00:00Z"
        )
        self.assertEqual(online_frame.contract_fingerprint, baseline)

    def test_backfill_audit_persisted_and_queryable_by_fingerprint(self) -> None:
        """Backfilled frames are recorded and discoverable via the contract fingerprint."""
        result = self.backfill.backfill(self.payload, reference_time="2026-12-05T10:00:00Z")
        record = self.audit.record_frame(
            result.frame, expected_config_hash=result.frame.config_hash
        )
        self.assertFalse(record.alert_triggered)
        self.assertEqual(record.contract_fingerprint, result.frame.contract_fingerprint)
        found = self.audit.list_by_contract_fingerprint(result.frame.contract_fingerprint)
        self.assertEqual(len(found), 1)
        self.assertEqual(found[0].frame_id, result.frame.frame_id)
        other = self.audit.list_by_contract_fingerprint("no-such-fingerprint")
        self.assertEqual(other, [])

    def test_backfill_output_self_verifies_against_fingerprint(self) -> None:
        """Backfill output carries an independent fingerprint check that passes."""
        result = self.backfill.backfill(self.payload, reference_time="2026-12-20T10:00:00Z")
        verification = result.verification
        self.assertTrue(verification["fingerprint_ok"])
        self.assertTrue(verification["verified"])
        self.assertEqual(verification["mismatches"], [])
        # Tampered bins are detected by the same independent check.
        from darkstore_replen_feats.replen_backfill import (
            verify_frame_against_snapshot,
        )
        from dataclasses import replace

        bad_row = replace(result.frame.rows[0], bin_indices={"velocity_bin": 99})
        tampered = replace(result.frame, rows=(bad_row,) + result.frame.rows[1:])
        checked = verify_frame_against_snapshot(tampered, result.resolution.snapshot)
        self.assertFalse(checked["verified"])
        self.assertEqual(len(checked["mismatches"]), 1)

    def test_contract_id_override_reconstructs_persisted_version(self) -> None:
        """Explicitly requesting a persisted contract_id reproduces its stored edges."""
        self._schedule_future(activate_now=False)
        result = self.backfill.backfill(self.payload, contract_id="CTR-FUTURE-V3")
        self.assertEqual(result.resolution.contract.contract_id, "CTR-FUTURE-V3")
        self.assertEqual(result.resolution.fallback_reason, "explicit_contract_id_override")

    def test_unknown_contract_id_raises(self) -> None:
        """Requesting a nonexistent contract_id raises ContractResolutionError."""
        with self.assertRaises(ContractResolutionError):
            self.backfill.backfill(self.payload, contract_id="CTR-MISSING")

    def test_stale_hash_rejected_against_pinned_snapshot(self) -> None:
        """A bridge call naming a stale hash but a pinned historical snapshot errors."""
        hist = HistoricalContractSpec(
            schema_version="v3",
            velocity_edges=(0.0, 5.0, 15.0, 35.0),
            spoilage_edges=(0.0, 0.02, 0.08, 0.20),
            shelf_hours_edges=(0.0, 8.0, 24.0, 72.0),
        )
        snap = hist.to_snapshot()
        with self.assertRaises(ContractBindingError):
            self.bridge.bin_canonical_vector(
                {"net_velocity_units_hr": 10.0},
                expected_config_hash=self.bridge.active_config_hash,
                snapshot=snap,
            )

    def test_batch_assembly_uses_one_contract_under_concurrent_swap(self) -> None:
        """Concurrent contract swaps never leak two contracts into one batch/frame."""
        errors: list[str] = []
        stop = threading.Event()

        def swapper() -> None:
            alt = build_snapshot_for_contract(
                schema_version="v3",
                config_hash="swap-hash",
                velocity_edges=(0.0, 1.0, 5.0, 50.0),
                spoilage_edges=(0.0, 0.01, 0.05, 0.5),
                shelf_hours_edges=(0.0, 2.0, 10.0, 200.0),
            )
            while not stop.is_set():
                self.bridge.bind_contract_snapshot(alt)
                self.bridge.bind_contract_snapshot(self.bridge.active_snapshot)

        worker = threading.Thread(target=swapper, daemon=True)
        worker.start()
        try:
            for _ in range(30):
                frame = self.pit.assemble_frame(
                    self.ingest.ingest_payload(self.payload), "2026-12-05T10:00:00Z"
                )
                hashes = {row.config_hash for row in frame.rows}
                if len(hashes) != 1 or frame.config_hash not in hashes:
                    errors.append(f"mixed contracts: {hashes} frame={frame.config_hash}")
                # Every row scored under the frame contract must report that same contract.
                if any(row.contract_version != frame.contract_version for row in frame.rows):
                    errors.append("mixed contract versions")
        finally:
            stop.set()
            worker.join(timeout=3)
        self.assertEqual(errors, [])

    def test_apply_contract_binding_builds_complete_snapshot_from_partial_edges(self) -> None:
        """apply_contract_binding accepts only velocity edges and fills the rest from defaults."""
        snap = self.bridge.apply_contract_binding(
            schema_version="v3",
            config_hash="partial-hash",
            velocity_edges=(0.0, 5.0, 15.0, 35.0, 70.0),
        )
        self.assertEqual(len(snap.spoilage_bins.edges), 6)
        self.assertEqual(len(snap.shelf_hours_bins.edges), 6)
        self.assertEqual(snap.config_hash, "partial-hash")


if __name__ == "__main__":
    unittest.main()

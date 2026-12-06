"""Unit tests for M6: replen_contract_store."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from darkstore_replen_feats.binning_schema_bridge import BinningSchemaBridgeService
from darkstore_replen_feats.core import OptimisticRevisionConflict, ReplenWalDatabase
from darkstore_replen_feats.outage_baseline_fallback import OutageBaselineFallbackService
from darkstore_replen_feats.replen_contract_store import (
    ContractOverlapError,
    ContractPublishRequest,
    ReplenContractStoreService,
)
from darkstore_replen_feats.replen_frame_audit import ReplenFrameAuditService


class TestReplenContractStore(unittest.TestCase):
    """Independent tests for SQLite WAL optimistic locking, overlap guard, and broadcasts."""

    def setUp(self) -> None:
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmp_dir.name) / "contract_test.db"
        self.db = ReplenWalDatabase(self.db_path)
        self.bridge = BinningSchemaBridgeService(initial_version="v3")
        self.fallback = OutageBaselineFallbackService(active_config_hash=self.bridge.active_config_hash)
        self.audit = ReplenFrameAuditService(db=self.db, active_config_hash=self.bridge.active_config_hash)
        self.store = ReplenContractStoreService(
            db=self.db,
            bridge_service=self.bridge,
            fallback_service=self.fallback,
            audit_service=self.audit,
        )
        self.store.ensure_seeded_default({"default_contract_version": "v3"})

    def tearDown(self) -> None:
        self.tmp_dir.cleanup()

    def test_wal_journal_mode_enabled_on_init(self) -> None:
        """Database enforces SQLite WAL mode and seeds revision 1."""
        self.assertEqual(self.db.fetch_wal_mode().lower(), "wal")
        active, rev = self.store.current_state()
        self.assertIsNotNone(active)
        self.assertEqual(rev, 1)

    def test_rejects_overlapping_effective_windows(self) -> None:
        """contract upgrade overlapping active effective window raises ContractOverlapError."""
        req = ContractPublishRequest(
            contract_id="CTR-OVERLAP",
            schema_version="v3",
            effective_from="2026-12-10T00:00:00Z",
            effective_to="2026-12-20T00:00:00Z",
            velocity_edges=(0.0, 5.0, 15.0),
            spoilage_edges=(0.0, 0.05, 0.20),
            shelf_hours_edges=(0.0, 12.0, 48.0),
            expected_revision=1,
        )
        with self.assertRaises(ContractOverlapError):
            self.store.upgrade_contract(req)
        _, rev = self.store.current_state()
        self.assertEqual(rev, 1)

    def test_allows_exact_abutting_window(self) -> None:
        """exact [end_a == start_b) abutment is allowed without overlap error."""
        req = ContractPublishRequest(
            contract_id="CTR-V3-ABUT",
            schema_version="v3",
            effective_from="2026-12-15T00:00:00Z",
            effective_to="2026-12-30T00:00:00Z",
            velocity_edges=(0.0, 3.0, 10.0, 25.0),
            spoilage_edges=(0.0, 0.02, 0.08, 0.25),
            shelf_hours_edges=(0.0, 6.0, 24.0, 72.0),
            expected_revision=1,
        )
        res = self.store.upgrade_contract(req)
        self.assertEqual(res.new_revision, 2)
        self.assertEqual(res.active_contract.contract_id, "CTR-V3-ABUT")

    def test_optimistic_lock_cas_rejects_stale_revision(self) -> None:
        """BEGIN IMMEDIATE CAS rejects concurrent writer with stale expected_revision."""
        req1 = ContractPublishRequest(
            contract_id="CTR-V3-WIN1",
            schema_version="v3",
            effective_from="2026-12-15T00:00:00Z",
            effective_to="2026-12-22T00:00:00Z",
            velocity_edges=(0.0, 4.0, 12.0),
            spoilage_edges=(0.0, 0.03, 0.12),
            shelf_hours_edges=(0.0, 8.0, 36.0),
            expected_revision=1,
        )
        self.store.upgrade_contract(req1)

        stale_req2 = ContractPublishRequest(
            contract_id="CTR-V3-STALE",
            schema_version="v3",
            effective_from="2026-12-22T00:00:00Z",
            effective_to="2026-12-30T00:00:00Z",
            velocity_edges=(0.0, 5.0, 18.0),
            spoilage_edges=(0.0, 0.04, 0.15),
            shelf_hours_edges=(0.0, 10.0, 40.0),
            expected_revision=1,
        )
        with self.assertRaises(OptimisticRevisionConflict):
            self.store.upgrade_contract(stale_req2)

    def test_upgrade_and_rollback_broadcast_config_hash_to_3_modules(self) -> None:
        """contract upgrade & rollback broadcast config_hash to bridge, fallback, and audit."""
        init_contract, _ = self.store.current_state()
        assert init_contract is not None
        before_invalidation = self.fallback.invalidation_count
        req = ContractPublishRequest(
            contract_id="CTR-V3-NEXT",
            schema_version="v3",
            effective_from="2026-12-15T00:00:00Z",
            effective_to="2026-12-31T00:00:00Z",
            velocity_edges=(0.0, 6.0, 18.0, 40.0),
            spoilage_edges=(0.0, 0.02, 0.07, 0.22),
            shelf_hours_edges=(0.0, 6.0, 20.0, 60.0),
            expected_revision=1,
        )
        up_res = self.store.upgrade_contract(req)
        new_hash = up_res.active_contract.config_hash
        self.assertEqual(
            up_res.broadcast_targets,
            ("binning_schema_bridge", "outage_baseline_fallback", "replen_frame_audit"),
        )
        self.assertEqual(self.bridge.active_config_hash, new_hash)
        self.assertEqual(self.fallback.active_config_hash, new_hash)
        self.assertEqual(self.audit.active_config_hash, new_hash)
        self.assertEqual(self.fallback.invalidation_count, before_invalidation + 1)

        rb_res = self.store.rollback_contract(
            target_contract_id=init_contract.contract_id,
            expected_revision=2,
        )
        self.assertEqual(rb_res.new_revision, 3)
        self.assertEqual(self.bridge.active_config_hash, init_contract.config_hash)
        self.assertEqual(self.fallback.active_config_hash, init_contract.config_hash)
        self.assertEqual(self.audit.active_config_hash, init_contract.config_hash)

    def test_contract_history_preserves_superseded_versions(self) -> None:
        """Contract history retains superseded and active revisions chronologically."""
        req = ContractPublishRequest(
            contract_id="CTR-V3-HIST",
            schema_version="v3",
            effective_from="2026-12-15T00:00:00Z",
            effective_to="2026-12-25T00:00:00Z",
            velocity_edges=(0.0, 3.0, 12.0),
            spoilage_edges=(0.0, 0.03, 0.12),
            shelf_hours_edges=(0.0, 8.0, 32.0),
            expected_revision=1,
        )
        self.store.upgrade_contract(req)
        hist = self.store.list_contract_history()
        self.assertEqual(len(hist), 2)
        self.assertEqual(hist[0]["status"], "superseded")
        self.assertEqual(hist[1]["status"], "active")


if __name__ == "__main__":
    unittest.main()

"""Unit tests for M2: binning_schema_bridge."""

from __future__ import annotations

import unittest

from darkstore_replen_feats.binning_schema_bridge import (
    BinningSchemaBridgeService,
    ContractBindingError,
    MonotonicBinSpec,
)


class TestBinningSchemaBridge(unittest.TestCase):
    """Independent tests for v1/v2/v3 column bridging and hash-bound binning."""

    def setUp(self) -> None:
        self.bridge = BinningSchemaBridgeService(initial_version="v3")

    def test_v1_column_renaming_to_canonical_v3(self) -> None:
        """v1 legacy column names map accurately to canonical v3 names."""
        row = self.bridge.bridge_metrics(
            raw_metrics={
                "qty_sold_1h": 18.0,
                "on_hand": 40.0,
                "waste_ratio": 0.04,
                "shelf_life_h": 16.0,
                "unit_price_fen": 100450.0,
            },
            source_version="v1",
        )
        self.assertEqual(row.canonical_metrics["net_velocity_units_hr"], 18.0)
        self.assertEqual(row.canonical_metrics["sellable_stock_qty"], 40.0)
        self.assertEqual(row.canonical_metrics["spoilage_loss_rate"], 0.04)
        self.assertEqual(row.missing_fields, ())
        self.assertIn("qty_sold_1h->net_velocity_units_hr", row.renamed_fields)

    def test_v2_column_renaming_and_bin_assignment(self) -> None:
        """v2 schema metrics rename cleanly and assign expected monotonic bins."""
        row = self.bridge.bridge_metrics(
            raw_metrics={
                "rolling_unit_velocity": 22.0,
                "avail_stock": 30.0,
                "shrink_rate": 0.05,
                "ttl_hours": 15.0,
                "tag_price_cents": 100990.0,
            },
            source_version="v2",
        )
        self.assertEqual(row.bin_indices["velocity_bin"], 4)
        self.assertEqual(row.bin_indices["spoilage_bin"], 3)
        self.assertEqual(row.bin_indices["shelf_hours_bin"], 3)

    def test_rejects_stale_config_hash(self) -> None:
        """bridging with stale expected_config_hash raises ContractBindingError."""
        old_hash = self.bridge.active_config_hash
        self.bridge.apply_contract_binding(
            schema_version="v3",
            config_hash="hash-v3-upgraded-002",
            velocity_edges=(0.0, 5.0, 15.0, 35.0, 70.0),
        )
        with self.assertRaises(ContractBindingError):
            self.bridge.bridge_metrics(
                raw_metrics={"net_velocity_units_hr": 10.0},
                source_version="v3",
                expected_config_hash=old_hash,
            )

    def test_rejects_non_monotonic_bin_edges(self) -> None:
        """MonotonicBinSpec rejects duplicate or decreasing bin boundaries."""
        with self.assertRaises(ValueError):
            MonotonicBinSpec("net_velocity_units_hr", (0.0, 10.0, 10.0, 20.0))

    def test_rebinning_updates_bin_index_after_contract_upgrade(self) -> None:
        """Updated bin edges produce shifted bin indices under new config_hash."""
        vec = {
            "net_velocity_units_hr": 14.0,
            "spoilage_loss_rate": 0.03,
            "remaining_shelf_hours": 20.0,
        }
        bins_before = self.bridge.bin_canonical_vector(vec)
        self.bridge.apply_contract_binding(
            schema_version="v3",
            config_hash="hash-v3-tight-bins",
            velocity_edges=(0.0, 20.0, 40.0, 80.0),
        )
        bins_after = self.bridge.bin_canonical_vector(vec, expected_config_hash="hash-v3-tight-bins")
        self.assertNotEqual(bins_before["velocity_bin"], bins_after["velocity_bin"])
        self.assertEqual(bins_after["velocity_bin"], 1)

    def test_binding_audit_trail_tracks_transitions(self) -> None:
        """Binding audit trail records initial and upgraded contract hashes."""
        self.bridge.apply_contract_binding(schema_version="v3", config_hash="hash-next-1")
        trail = self.bridge.binding_audit_trail()
        self.assertEqual(len(trail), 2)
        self.assertEqual(trail[-1]["config_hash"], "hash-next-1")


if __name__ == "__main__":
    unittest.main()

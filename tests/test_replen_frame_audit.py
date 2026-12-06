"""Unit tests for M7: replen_frame_audit."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from darkstore_replen_feats.core import ReplenWalDatabase
from darkstore_replen_feats.point_in_time_joiner import (
    AssembledFeatureFrame,
    AssembledFeatureRow,
    PitCutoffViolationSummary,
)
from darkstore_replen_feats.replen_frame_audit import ReplenFrameAuditService


class TestReplenFrameAudit(unittest.TestCase):
    """Independent tests for frame lineage recording, fallback alerts, and atomic export."""

    def setUp(self) -> None:
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.db = ReplenWalDatabase(Path(self.tmp_dir.name) / "audit_test.db")
        self.audit = ReplenFrameAuditService(
            db=self.db,
            max_fallback_ratio_alert=0.35,
            active_config_hash="hash-active-01",
        )

    def tearDown(self) -> None:
        self.tmp_dir.cleanup()

    def _make_frame(
        self,
        frame_id: str,
        config_hash: str,
        fallback_flags: tuple[bool, ...],
    ) -> AssembledFeatureFrame:
        rows = []
        for idx, fb in enumerate(fallback_flags):
            rows.append(
                AssembledFeatureRow(
                    darkstore_id=f"DS-{idx}",
                    city_region="east-shanghai",
                    sku_id=f"SKU-{idx}",
                    sku_category="leafy_veg",
                    temp_zone="chilled",
                    contract_version="v3",
                    config_hash=config_hash,
                    event_count_used=0 if fb else 2,
                    future_events_dropped=0,
                    used_fallback=fb,
                    prior_tier="city_region_temp_category" if fb else "live_telemetry",
                    degradation_codes=("DEGR_HEARTBEAT_SILENT",) if fb else ("LIVE_STREAM",),
                    canonical_metrics={"net_velocity_units_hr": 10.0},
                    zscores={"net_velocity_units_hr": 0.0},
                    bin_indices={"velocity_bin": 2},
                    replen_urgency_score=3.5,
                )
            )
        return AssembledFeatureFrame(
            frame_id=frame_id,
            decision_ts="2026-12-05T10:00:00Z",
            contract_version="v3",
            config_hash=config_hash,
            rows=tuple(rows),
            pit_summary=PitCutoffViolationSummary(
                decision_ts="2026-12-05T10:00:00Z",
                total_candidate_events=4,
                accepted_before_cutoff=4,
                dropped_future_leak_events=0,
            ),
        )

    def test_records_healthy_frame_without_alert(self) -> None:
        """Low fallback ratio matching active config_hash records alert_triggered=False."""
        frame = self._make_frame("FRM-HEALTHY", "hash-active-01", (False, False, False, False))
        rec = self.audit.record_frame(frame)
        self.assertEqual(rec.fallback_ratio, 0.0)
        self.assertFalse(rec.alert_triggered)
        self.assertTrue(rec.lineage_summary["hash_matched"])

    def test_triggers_alert_on_high_fallback_ratio(self) -> None:
        """Fallback ratio exceeding max_fallback_ratio_alert sets alert_triggered=True."""
        frame = self._make_frame("FRM-DEGR", "hash-active-01", (True, True, False))
        rec = self.audit.record_frame(frame)
        self.assertAlmostEqual(rec.fallback_ratio, 2.0 / 3.0, places=5)
        self.assertTrue(rec.alert_triggered)

    def test_triggers_alert_on_config_hash_mismatch(self) -> None:
        """Frame assembled under stale config_hash triggers lineage mismatch alert."""
        frame = self._make_frame("FRM-STALE", "hash-stale-99", (False, False))
        rec = self.audit.record_frame(frame)
        self.assertFalse(rec.lineage_summary["hash_matched"])
        self.assertTrue(rec.alert_triggered)

    def test_handles_empty_frame_without_zero_division(self) -> None:
        """Empty frame with 0 rows records fallback_ratio=0.0 safely."""
        frame = self._make_frame("FRM-EMPTY", "hash-active-01", ())
        rec = self.audit.record_frame(frame)
        self.assertEqual(rec.total_rows, 0)
        self.assertEqual(rec.fallback_ratio, 0.0)

    def test_queries_recent_persisted_records_and_health_summary(self) -> None:
        """Recent query returns persisted WAL ledger entries and accurate aggregate health."""
        self.audit.record_frame(self._make_frame("FRM-1", "hash-active-01", (False, True)))
        self.audit.record_frame(self._make_frame("FRM-2", "hash-active-01", (False, False)))
        recent = self.audit.list_recent(limit=10)
        self.assertEqual(len(recent), 2)
        summary = self.audit.summarize_health(limit=10)
        self.assertEqual(summary["frames_audited"], 2)
        self.assertAlmostEqual(summary["avg_fallback_ratio"], 0.25, places=5)

    def test_atomic_json_export_snapshot_and_hash_history(self) -> None:
        """Export writes valid atomic JSON without leftover temp files and tracks hash history."""
        self.audit.bind_active_config_hash("hash-active-02")
        self.audit.record_frame(self._make_frame("FRM-EXP", "hash-active-02", (False,)))
        out_file = Path(self.tmp_dir.name) / "exports" / "audit_snap.json"
        report = self.audit.export_snapshot(out_file)
        self.assertTrue(out_file.is_file())
        leftover_tmps = list(out_file.parent.glob("*.tmp"))
        self.assertEqual(leftover_tmps, [])
        loaded = json.loads(out_file.read_text(encoding="utf-8"))
        self.assertEqual(loaded["active_config_hash"], "hash-active-02")
        self.assertEqual(report.record_count, 1)
        self.assertEqual(self.audit.observed_hash_history, ("hash-active-01", "hash-active-02"))


if __name__ == "__main__":
    unittest.main()

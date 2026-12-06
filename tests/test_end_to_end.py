"""End-to-end integration, CLI, contract propagation, and live HTTP server tests."""

from __future__ import annotations

from contextlib import redirect_stdout
import io
import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path

from darkstore_replen_feats.cli import main as cli_main
from darkstore_replen_feats.cli import run_degraded, run_demo
from darkstore_replen_feats.core import load_json_config
from darkstore_replen_feats.server import (
    ReplenPipelineRuntime,
    create_http_server,
    resolve_project_root,
)


class TestEndToEndReplenPipeline(unittest.TestCase):
    """Full workflow tests covering CLI, version broadcast, WAL persistence, and HTTP API."""

    def setUp(self) -> None:
        self.tmp_dir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmp_dir.name) / "e2e_replen.db"
        self.export_dir = Path(self.tmp_dir.name) / "exports"
        self.root = resolve_project_root()

    def tearDown(self) -> None:
        self.tmp_dir.cleanup()

    def _http_json(
        self,
        url: str,
        method: str = "GET",
        payload: dict[str, object] | None = None,
    ) -> tuple[int, dict[str, object]]:
        data = None if payload is None else json.dumps(payload).encode("utf-8")
        headers = {"Content-Type": "application/json"} if data is not None else {}
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as err:
            return err.code, json.loads(err.read().decode("utf-8"))

    def test_cli_demo_and_degraded_end_to_end(self) -> None:
        """CLI demo and degraded workflows produce valid JSON, WAL mode, and audit exports."""
        demo_out = run_demo(db_path=str(self.db_path))
        self.assertEqual(demo_out["mode"], "demo")
        self.assertEqual(demo_out["wal_mode"].lower(), "wal")
        self.assertEqual(demo_out["result"]["frame"]["total_rows"], 5)
        self.assertEqual(demo_out["result"]["frame"]["fallback_rows"], 1)

        degr_db = Path(self.tmp_dir.name) / "degraded_e2e.db"
        degr_out = run_degraded(db_path=str(degr_db))
        self.assertEqual(degr_out["mode"], "degraded")
        self.assertEqual(degr_out["result"]["ingest_diagnostics"]["dropped_outside_window"], 2)
        self.assertEqual(degr_out["result"]["frame"]["fallback_rows"], 2)

    def test_cli_main_subcommands_exit_zero(self) -> None:
        """CLI main handles demo, assemble-frame, and upgrade-contract subcommands."""
        sample_file = self.root / "sample_data" / "darkstore_sku_events.json"
        buf1 = io.StringIO()
        with redirect_stdout(buf1):
            rc_assemble = cli_main(
                ["--db-path", str(self.db_path), "assemble-frame", "--input", str(sample_file)]
            )
        self.assertEqual(rc_assemble, 0)
        self.assertIn("frame", json.loads(buf1.getvalue()))

        buf2 = io.StringIO()
        with redirect_stdout(buf2):
            rc_upgrade = cli_main(
                [
                    "--db-path",
                    str(self.db_path),
                    "upgrade-contract",
                    "--contract-id",
                    "CTR-CLI-V3",
                    "--effective-from",
                    "2026-12-16T00:00:00Z",
                    "--effective-to",
                    "2026-12-31T00:00:00Z",
                ]
            )
        self.assertEqual(rc_upgrade, 0)
        self.assertEqual(json.loads(buf2.getvalue())["action"], "upgrade")

        # contract-history lists persisted versions.
        buf3 = io.StringIO()
        with redirect_stdout(buf3):
            rc_hist = cli_main(["--db-path", str(self.db_path), "contract-history"])
        self.assertEqual(rc_hist, 0)
        hist = json.loads(buf3.getvalue())
        self.assertEqual(len(hist["versions"]), 2)

        # backfill re-scores the sample; because the online contract was just upgraded
        # (CTR-CLI-V3) while the 2026-12-05 window belongs to CTR-V3-INIT, the frames differ.
        # The point of the CLI smoke test is that both resolution and reconciliation succeed.
        buf4 = io.StringIO()
        with redirect_stdout(buf4):
            rc_bf = cli_main(
                [
                    "--db-path",
                    str(self.db_path),
                    "backfill",
                    "--input",
                    str(sample_file),
                    "--reference-time",
                    "2026-12-05T10:00:00Z",
                ]
            )
        self.assertEqual(rc_bf, 0)
        bf = json.loads(buf4.getvalue())
        self.assertEqual(bf["backfill"]["resolution"]["contract_id"], "CTR-V3-INIT")
        self.assertTrue(bf["backfill"]["verification"]["verified"])
        self.assertFalse(bf["reconciliation"]["contracts_identical"])
        self.assertFalse(bf["reconciliation"]["bins_match"])

        # scheduled upgrade is stored without broadcasting.
        buf5 = io.StringIO()
        with redirect_stdout(buf5):
            rc_sched = cli_main(
                [
                    "--db-path",
                    str(self.db_path),
                    "upgrade-contract",
                    "--contract-id",
                    "CTR-CLI-SCHED",
                    "--effective-from",
                    "2026-12-31T00:00:00Z",
                    "--effective-to",
                    "2027-01-15T00:00:00Z",
                    "--schedule",
                ]
            )
        self.assertEqual(rc_sched, 0)
        sched = json.loads(buf5.getvalue())
        self.assertEqual(sched["action"], "schedule")
        self.assertEqual(sched["broadcast_targets"], [])

    def test_contract_upgrade_propagates_hash_across_three_modules_and_frames(self) -> None:
        """Contract upgrade broadcasts config_hash to bridge, fallback, and audit, and stamps new frames."""
        runtime = ReplenPipelineRuntime(db_path=self.db_path, export_dir=self.export_dir)
        sample_payload = load_json_config(self.root / "sample_data" / "darkstore_sku_events.json")
        before = runtime.assemble_features(sample_payload)
        hash_before = before["frame"]["config_hash"]

        upgrade_res = runtime.upgrade_contract(
            {
                "contract_id": "CTR-E2E-V3-UP",
                "schema_version": "v3",
                "effective_from": "2026-12-15T00:00:00Z",
                "effective_to": "2026-12-31T00:00:00Z",
                "velocity_edges": [0.0, 5.0, 15.0, 30.0, 60.0],
                "spoilage_edges": [0.0, 0.02, 0.06, 0.15, 0.35],
                "shelf_hours_edges": [0.0, 6.0, 18.0, 42.0, 96.0],
                "expected_revision": 1,
                "operator": "e2e-test",
            }
        )
        new_hash = upgrade_res["active_contract"]["config_hash"]
        self.assertNotEqual(new_hash, hash_before)
        after = runtime.assemble_features(sample_payload)
        self.assertEqual(after["module_hashes"]["binning_schema_bridge"], new_hash)
        self.assertEqual(after["module_hashes"]["outage_baseline_fallback"], new_hash)
        self.assertEqual(after["module_hashes"]["replen_frame_audit"], new_hash)
        self.assertEqual(after["frame"]["config_hash"], new_hash)

    def test_live_http_server_healthz_routes_and_assemble(self) -> None:
        """Live ThreadingHTTPServer serves /healthz, /routes, /assemble, and /audit/recent."""
        runtime = ReplenPipelineRuntime(db_path=self.db_path, export_dir=self.export_dir)
        server = create_http_server(host="127.0.0.1", port=0, runtime=runtime)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            base = f"http://127.0.0.1:{port}"
            code_h, health = self._http_json(f"{base}/healthz")
            self.assertEqual(code_h, 200)
            self.assertEqual(health["status"], "ok")
            self.assertEqual(health["journal_mode"], "wal")

            code_r, routes = self._http_json(f"{base}/routes")
            self.assertEqual(code_r, 200)
            self.assertEqual(len(routes["routes"]), 9)

            sample_payload = load_json_config(self.root / "sample_data" / "darkstore_sku_events.json")
            code_a, assembled = self._http_json(
                f"{base}/api/v1/replen/features/assemble",
                method="POST",
                payload=sample_payload,
            )
            self.assertEqual(code_a, 200)
            self.assertEqual(assembled["frame"]["total_rows"], 5)

            code_q, audit_recent = self._http_json(f"{base}/api/v1/replen/audit/recent?limit=5")
            self.assertEqual(code_q, 200)
            self.assertEqual(len(audit_recent["records"]), 1)
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)

    def test_live_http_backfill_schedule_and_fingerprint_lookup(self) -> None:
        """HTTP backfill resolves an effective contract, reconciles online, and audits by fingerprint."""
        runtime = ReplenPipelineRuntime(db_path=self.db_path, export_dir=self.export_dir)
        server = create_http_server(host="127.0.0.1", port=0, runtime=runtime)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            base = f"http://127.0.0.1:{port}"
            sample_payload = load_json_config(self.root / "sample_data" / "darkstore_sku_events.json")

            # Schedule a future contract that must NOT be broadcast to online modules.
            code_s, scheduled = self._http_json(
                f"{base}/api/v1/replen/contract/upgrade",
                method="POST",
                payload={
                    "contract_id": "CTR-FUTURE-V3",
                    "schema_version": "v3",
                    "effective_from": "2026-12-15T00:00:00Z",
                    "effective_to": "2026-12-31T00:00:00Z",
                    "velocity_edges": [0.0, 6.0, 18.0, 40.0],
                    "spoilage_edges": [0.0, 0.03, 0.10, 0.25],
                    "shelf_hours_edges": [0.0, 8.0, 24.0, 60.0],
                    "expected_revision": 1,
                    "activate_now": False,
                },
            )
            self.assertEqual(code_s, 200)
            self.assertEqual(scheduled["action"], "schedule")
            self.assertEqual(scheduled["broadcast_targets"], [])

            code_h, health = self._http_json(f"{base}/healthz")
            self.assertEqual(code_h, 200)
            self.assertEqual(health["active_contract_id"], "CTR-V3-INIT")

            # Backfill into the INIT window: matches online bins/urgency exactly.
            code_b, bf = self._http_json(
                f"{base}/api/v1/replen/features/backfill",
                method="POST",
                payload={"payload": sample_payload, "reference_time": "2026-12-05T10:00:00Z"},
            )
            self.assertEqual(code_b, 200)
            self.assertEqual(bf["backfill"]["resolution"]["contract_id"], "CTR-V3-INIT")
            self.assertTrue(bf["backfill"]["resolution"]["matched_window"])
            self.assertTrue(bf["reconciliation"]["bins_match"])
            self.assertTrue(bf["reconciliation"]["urgency_match"])

            # Backfill into the scheduled window: different bins, online reconciliation flags it.
            code_b2, bf2 = self._http_json(
                f"{base}/api/v1/replen/features/backfill",
                method="POST",
                payload={"payload": sample_payload, "reference_time": "2026-12-20T10:00:00Z"},
            )
            self.assertEqual(code_b2, 200)
            self.assertEqual(
                bf2["backfill"]["resolution"]["contract_id"], "CTR-FUTURE-V3"
            )
            self.assertFalse(bf2["reconciliation"]["bins_match"])
            self.assertFalse(bf2["reconciliation"]["contracts_identical"])

            fingerprint = bf2["audit"]["contract_fingerprint"]
            code_f, by_fp = self._http_json(
                f"{base}/api/v1/replen/audit/by-fingerprint?fingerprint={fingerprint}"
            )
            self.assertEqual(code_f, 200)
            self.assertGreaterEqual(by_fp["record_count"], 1)
            self.assertEqual(by_fp["records"][0]["contract_fingerprint"], fingerprint)

            code_hist, hist = self._http_json(f"{base}/api/v1/replen/contract/history")
            self.assertEqual(code_hist, 200)
            statuses = {row["status"] for row in hist["versions"]}
            self.assertIn("scheduled", statuses)
            self.assertIn("active", statuses)

            # Assemble online after schedule: still uses the INIT contract for bins.
            code_a, assembled = self._http_json(
                f"{base}/api/v1/replen/features/assemble",
                method="POST",
                payload=sample_payload,
            )
            self.assertEqual(code_a, 200)
            self.assertEqual(
                assembled["frame"]["contract_fingerprint"],
                bf["backfill"]["frame"]["contract_fingerprint"],
            )
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)

    def test_live_http_server_upgrade_conflict_and_rollback(self) -> None:
        """Live HTTP server enforces CAS conflict (409), overlap (422), and rollback (200)."""
        runtime = ReplenPipelineRuntime(db_path=self.db_path, export_dir=self.export_dir)
        server = create_http_server(host="127.0.0.1", port=0, runtime=runtime)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            base = f"http://127.0.0.1:{port}"
            code_conflict, _ = self._http_json(
                f"{base}/api/v1/replen/contract/upgrade",
                method="POST",
                payload={
                    "contract_id": "CTR-STALE",
                    "schema_version": "v3",
                    "effective_from": "2026-12-15T00:00:00Z",
                    "effective_to": "2026-12-30T00:00:00Z",
                    "velocity_edges": [0.0, 5.0, 20.0],
                    "spoilage_edges": [0.0, 0.05, 0.2],
                    "shelf_hours_edges": [0.0, 12.0, 48.0],
                    "expected_revision": 99,
                },
            )
            self.assertEqual(code_conflict, 409)

            code_overlap, _ = self._http_json(
                f"{base}/api/v1/replen/contract/upgrade",
                method="POST",
                payload={
                    "contract_id": "CTR-OVERLAP-HTTP",
                    "schema_version": "v3",
                    "effective_from": "2026-12-10T00:00:00Z",
                    "effective_to": "2026-12-20T00:00:00Z",
                    "velocity_edges": [0.0, 5.0, 20.0],
                    "spoilage_edges": [0.0, 0.05, 0.2],
                    "shelf_hours_edges": [0.0, 12.0, 48.0],
                    "expected_revision": 1,
                },
            )
            self.assertEqual(code_overlap, 422)

            code_up, up = self._http_json(
                f"{base}/api/v1/replen/contract/upgrade",
                method="POST",
                payload={
                    "contract_id": "CTR-HTTP-V3-2",
                    "schema_version": "v3",
                    "effective_from": "2026-12-15T00:00:00Z",
                    "effective_to": "2026-12-30T00:00:00Z",
                    "velocity_edges": [0.0, 5.0, 20.0],
                    "spoilage_edges": [0.0, 0.05, 0.2],
                    "shelf_hours_edges": [0.0, 12.0, 48.0],
                    "expected_revision": 1,
                },
            )
            self.assertEqual(code_up, 200)
            self.assertEqual(up["new_revision"], 2)

            code_rb, rb = self._http_json(
                f"{base}/api/v1/replen/contract/rollback",
                method="POST",
                payload={
                    "target_contract_id": "CTR-V3-INIT",
                    "expected_revision": 2,
                },
            )
            self.assertEqual(code_rb, 200)
            self.assertEqual(rb["new_revision"], 3)
            self.assertEqual(rb["active_contract"]["contract_id"], "CTR-V3-INIT")
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)

    def test_wal_persists_contract_and_audit_across_runtime_restart(self) -> None:
        """Restarting ReplenPipelineRuntime on same WAL DB preserves contract revision and audit ledger."""
        rt1 = ReplenPipelineRuntime(db_path=self.db_path, export_dir=self.export_dir)
        sample_payload = load_json_config(self.root / "sample_data" / "darkstore_sku_events.json")
        rt1.assemble_features(sample_payload)
        rt1.upgrade_contract(
            {
                "contract_id": "CTR-PERSIST-V3",
                "schema_version": "v3",
                "effective_from": "2026-12-15T00:00:00Z",
                "effective_to": "2026-12-31T00:00:00Z",
                "velocity_edges": [0.0, 4.0, 14.0, 36.0],
                "spoilage_edges": [0.0, 0.02, 0.08, 0.25],
                "shelf_hours_edges": [0.0, 8.0, 24.0, 72.0],
                "expected_revision": 1,
            }
        )

        rt2 = ReplenPipelineRuntime(db_path=self.db_path, export_dir=self.export_dir)
        active, rev = rt2.contract_store.current_state()
        self.assertIsNotNone(active)
        assert active is not None
        self.assertEqual(rev, 2)
        self.assertEqual(active.contract_id, "CTR-PERSIST-V3")
        self.assertEqual(len(rt2.audit_service.list_recent(limit=10)), 1)


if __name__ == "__main__":
    unittest.main()

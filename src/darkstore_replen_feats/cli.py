"""CLI entrypoint for darkstore replenishment feature assembly and contract operations."""

from __future__ import annotations

import argparse
import json
import sys
import tempfile
from pathlib import Path
from typing import Sequence

from darkstore_replen_feats.core.replen_wal_db import load_json_config
from darkstore_replen_feats.server import ReplenPipelineRuntime, resolve_project_root


def _build_runtime(db_path: str | None) -> ReplenPipelineRuntime:
    if db_path:
        db_parent = Path(db_path).resolve().parent
        return ReplenPipelineRuntime(
            db_path=db_path,
            export_dir=db_parent / "exports",
        )
    tmp_dir = Path(tempfile.mkdtemp(prefix="darkstore_cli_"))
    return ReplenPipelineRuntime(
        db_path=tmp_dir / "cli_replen.db",
        export_dir=tmp_dir / "exports",
    )


def run_demo(db_path: str | None = None) -> dict[str, object]:
    """Run clean darkstore sample stream through the full replenishment pipeline."""
    root = resolve_project_root()
    runtime = _build_runtime(db_path)
    payload = load_json_config(root / "sample_data" / "darkstore_sku_events.json")
    result = runtime.assemble_features(payload)
    export_report = runtime.audit_service.export_snapshot(
        runtime.export_dir / "demo_audit_snapshot.json"
    )
    return {
        "mode": "demo",
        "wal_mode": runtime.db.fetch_wal_mode(),
        "result": result,
        "export": export_report.to_dict(),
    }


def run_degraded(db_path: str | None = None) -> dict[str, object]:
    """Run dirty/outage darkstore stream demonstrating cutoff filtering and regional fallback."""
    root = resolve_project_root()
    runtime = _build_runtime(db_path)
    payload = load_json_config(root / "sample_data" / "dirty_darkstore_streams.json")
    result = runtime.assemble_features(payload)
    export_report = runtime.audit_service.export_snapshot(
        runtime.export_dir / "degraded_audit_snapshot.json"
    )
    return {
        "mode": "degraded",
        "wal_mode": runtime.db.fetch_wal_mode(),
        "result": result,
        "export": export_report.to_dict(),
    }


def run_assemble_frame(input_path: str, db_path: str | None = None) -> dict[str, object]:
    """Assemble replenishment features from a user-supplied JSON stream file."""
    runtime = _build_runtime(db_path)
    payload = load_json_config(input_path)
    return runtime.assemble_features(payload)


def run_upgrade_contract(args: argparse.Namespace) -> dict[str, object]:
    """Execute a WAL-locked contract upgrade (optionally scheduled) from CLI arguments."""
    runtime = _build_runtime(args.db_path)
    _, current_rev = runtime.contract_store.current_state()
    expected_rev = args.expected_revision if args.expected_revision is not None else current_rev
    payload = {
        "contract_id": args.contract_id,
        "schema_version": args.schema_version,
        "effective_from": args.effective_from,
        "effective_to": args.effective_to,
        "velocity_edges": [float(x) for x in args.velocity_edges.split(",")],
        "spoilage_edges": [float(x) for x in args.spoilage_edges.split(",")],
        "shelf_hours_edges": [float(x) for x in args.shelf_hours_edges.split(",")],
        "expected_revision": expected_rev,
        "operator": args.operator,
        "activate_now": not args.schedule,
    }
    return runtime.upgrade_contract(payload)


def run_backfill(args: argparse.Namespace) -> dict[str, object]:
    """Re-score a stream under the contract effective at a reference time and reconcile."""
    runtime = _build_runtime(args.db_path)
    payload = load_json_config(args.input)
    historical = None
    if args.velocity_edges and args.spoilage_edges and args.shelf_hours_edges:
        historical = {
            "schema_version": args.schema_version,
            "velocity_edges": [float(x) for x in args.velocity_edges.split(",")],
            "spoilage_edges": [float(x) for x in args.spoilage_edges.split(",")],
            "shelf_hours_edges": [float(x) for x in args.shelf_hours_edges.split(",")],
            "config_hash": args.historical_config_hash or "",
        }
    return runtime.backfill_features(
        payload,
        reference_time=args.reference_time,
        historical_contract=historical,
        contract_id=args.contract_id,
        reconcile_online=not args.no_reconcile,
    )


def run_contract_history(db_path: str | None = None) -> dict[str, object]:
    """List all persisted contract versions with their effective windows."""
    runtime = _build_runtime(db_path)
    versions = runtime.contract_store.list_contract_history()
    return {
        "revision": runtime.contract_store.current_state()[1],
        "active_config_hash": runtime.bridge_service.active_config_hash,
        "versions": versions,
    }


def build_parser() -> argparse.ArgumentParser:
    """Build CLI argument parser for demo, degrade, assemble, backfill, and contract ops."""
    parser = argparse.ArgumentParser(
        prog="darkstore-replen-feats",
        description="Fresh darkstore replenishment feature bridging and outage fallback CLI",
    )
    parser.add_argument("--db-path", default=None, help="Optional SQLite WAL database path")
    subparsers = parser.add_subparsers(dest="command", required=True)

    subparsers.add_parser("demo", help="Run canonical v1/v2/v3 sample darkstore stream")
    subparsers.add_parser("degraded", help="Run dirty outage and future-leakage edge cases")

    assemble_p = subparsers.add_parser("assemble-frame", help="Assemble frame from JSON file")
    assemble_p.add_argument("--input", required=True, help="Path to stream event JSON file")

    backfill_p = subparsers.add_parser(
        "backfill",
        help="Re-score a stream under the contract effective at a reference time",
    )
    backfill_p.add_argument("--input", required=True, help="Path to stream event JSON file")
    backfill_p.add_argument(
        "--reference-time",
        default=None,
        help="Decision timestamp to resolve the effective contract (defaults to decision_ts)",
    )
    backfill_p.add_argument(
        "--contract-id", default=None, help="Reconstruct a specific persisted contract_id"
    )
    backfill_p.add_argument(
        "--schema-version", default="v3", help="Schema version for an explicit historical contract"
    )
    backfill_p.add_argument(
        "--velocity-edges", default=None, help="Explicit historical velocity bin edges"
    )
    backfill_p.add_argument(
        "--spoilage-edges", default=None, help="Explicit historical spoilage bin edges"
    )
    backfill_p.add_argument(
        "--shelf-hours-edges", default=None, help="Explicit historical shelf-hour bin edges"
    )
    backfill_p.add_argument(
        "--historical-config-hash",
        default="",
        help="Optional historical config_hash to stamp on the explicit contract",
    )
    backfill_p.add_argument(
        "--no-reconcile",
        action="store_true",
        help="Skip reconciling the backfilled frame against the live contract",
    )

    history_p = subparsers.add_parser(
        "contract-history",
        help="List persisted contract versions and their effective windows",
    )
    history_p.add_argument("--limit", type=int, default=50)

    upgrade_p = subparsers.add_parser(
        "upgrade-contract",
        help="Upgrade active feature contract in SQLite WAL store",
    )
    upgrade_p.add_argument("--contract-id", required=True)
    upgrade_p.add_argument("--schema-version", default="v3")
    upgrade_p.add_argument("--effective-from", default="2026-12-15T00:00:00Z")
    upgrade_p.add_argument("--effective-to", default="2026-12-31T00:00:00Z")
    upgrade_p.add_argument("--velocity-edges", default="0.0,3.0,9.0,22.0,48.0,96.0")
    upgrade_p.add_argument("--spoilage-edges", default="0.0,0.02,0.05,0.12,0.25,0.50")
    upgrade_p.add_argument("--shelf-hours-edges", default="0.0,4.0,12.0,28.0,64.0,128.0")
    upgrade_p.add_argument("--expected-revision", type=int, default=None)
    upgrade_p.add_argument("--operator", default="cli")
    upgrade_p.add_argument(
        "--schedule",
        action="store_true",
        help="Store as scheduled (do not activate or broadcast) for the future window",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Parse CLI arguments, execute selected subcommand, and print JSON output."""
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command == "demo":
        output = run_demo(db_path=args.db_path)
    elif args.command == "degraded":
        output = run_degraded(db_path=args.db_path)
    elif args.command == "assemble-frame":
        output = run_assemble_frame(input_path=args.input, db_path=args.db_path)
    elif args.command == "upgrade-contract":
        output = run_upgrade_contract(args)
    elif args.command == "backfill":
        output = run_backfill(args)
    elif args.command == "contract-history":
        output = run_contract_history(db_path=args.db_path)
    else:
        parser.error(f"Unsupported command: {args.command}")
        return 2

    print(json.dumps(output, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())

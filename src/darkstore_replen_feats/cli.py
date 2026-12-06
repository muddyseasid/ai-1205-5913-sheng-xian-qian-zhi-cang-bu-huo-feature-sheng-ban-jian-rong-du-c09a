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
    """Execute a WAL-locked contract upgrade from CLI arguments."""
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
    }
    return runtime.upgrade_contract(payload)


def build_parser() -> argparse.ArgumentParser:
    """Build CLI argument parser with demo, degraded, assemble-frame, and upgrade-contract."""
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
    else:
        parser.error(f"Unsupported command: {args.command}")
        return 2

    print(json.dumps(output, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())

"""Stdlib ThreadingHTTPServer and runtime wiring for darkstore replenishment features."""

from __future__ import annotations

import json
import os
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Mapping
from urllib.parse import parse_qs, urlparse

from darkstore_replen_feats.binning_schema_bridge.service import BinningSchemaBridgeService
from darkstore_replen_feats.core.replen_wal_db import (
    OptimisticRevisionConflict,
    ReplenWalDatabase,
    load_json_config,
)
from darkstore_replen_feats.outage_baseline_fallback.service import OutageBaselineFallbackService
from darkstore_replen_feats.point_in_time_joiner.service import PointInTimeJoinerService
from darkstore_replen_feats.replen_backfill.service import (
    ContractResolutionError,
    HistoricalBackfillService,
    HistoricalContractSpec,
    reconcile_frames,
)
from darkstore_replen_feats.replen_contract_store.contracts import (
    ContractOverlapError,
    ContractPublishRequest,
)
from darkstore_replen_feats.replen_contract_store.service import ReplenContractStoreService
from darkstore_replen_feats.replen_frame_audit.service import ReplenFrameAuditService
from darkstore_replen_feats.sku_velocity_ingest.service import SkuVelocityIngestService
from darkstore_replen_feats.welford_scaler_ops.contracts import WelfordConfig
from darkstore_replen_feats.welford_scaler_ops.service import WelfordScalerService


def resolve_project_root() -> Path:
    """Resolve repository root directory from package location."""
    return Path(__file__).resolve().parents[2]


class ReplenPipelineRuntime:
    """Wires SQLite WAL store, all 7 feature modules, and contract broadcast graph."""

    def __init__(
        self,
        db_path: str | Path | None = None,
        config_dir: str | Path | None = None,
        prior_path: str | Path | None = None,
        export_dir: str | Path | None = None,
    ) -> None:
        root = resolve_project_root()
        cfg_dir = Path(config_dir or os.environ.get("REPLEN_CONFIG_DIR") or (root / "configs"))
        self.export_dir = Path(
            export_dir or os.environ.get("REPLEN_EXPORT_DIR") or (root / "exports")
        )
        self.defaults = load_json_config(cfg_dir / "replen_defaults.json")
        self.policies = load_json_config(cfg_dir / "replen_policies.json")

        priors_file = Path(prior_path or (root / "sample_data" / "region_baseline_priors.json"))
        prior_payload = load_json_config(priors_file) if priors_file.is_file() else {}

        self.db = ReplenWalDatabase(db_path=db_path)
        self.ingest_service = SkuVelocityIngestService(
            default_window_seconds=int(self.defaults.get("window_seconds", 3600))
        )
        self.bridge_service = BinningSchemaBridgeService(
            initial_version=str(self.defaults.get("default_contract_version", "v3")),
            defaults_config=self.defaults,
        )
        self.welford_service = WelfordScalerService(
            config=WelfordConfig(
                variance_eps=float(self.defaults.get("welford_variance_eps", 1e-6)),
                zscore_clip_limit=float(self.defaults.get("zscore_clip_limit", 4.5)),
            )
        )
        self.fallback_service = OutageBaselineFallbackService(
            prior_payload=prior_payload,
            max_silence_sec=float(self.policies.get("heartbeat_max_silence_sec", 180)),
            active_config_hash=self.bridge_service.active_config_hash,
        )
        self.audit_service = ReplenFrameAuditService(
            db=self.db,
            max_fallback_ratio_alert=float(self.policies.get("max_fallback_ratio_alert", 0.35)),
            active_config_hash=self.bridge_service.active_config_hash,
        )
        self.contract_store = ReplenContractStoreService(
            db=self.db,
            bridge_service=self.bridge_service,
            fallback_service=self.fallback_service,
            audit_service=self.audit_service,
        )
        self.contract_store.ensure_seeded_default(self.defaults)
        self.pit_joiner = PointInTimeJoinerService(
            ingest_service=self.ingest_service,
            bridge_service=self.bridge_service,
            welford_service=self.welford_service,
            fallback_service=self.fallback_service,
        )
        self.backfill_service = HistoricalBackfillService(
            ingest_service=self.ingest_service,
            pit_service=self.pit_joiner,
            contract_store=self.contract_store,
            bridge_service=self.bridge_service,
        )

    def assemble_features(self, payload: Mapping[str, Any]) -> dict[str, Any]:
        """Execute ingest -> bridge -> Welford -> fallback -> PIT join -> audit."""
        summary = self.ingest_service.ingest_payload(payload)
        decision_ts_str = str(
            payload.get("decision_ts") or payload.get("window_end") or summary.window.end_ts.isoformat()
        )
        frame = self.pit_joiner.assemble_frame(
            ingest_summary=summary,
            decision_ts_str=decision_ts_str,
        )
        audit_record = self.audit_service.record_frame(frame)
        return {
            "ingest_diagnostics": summary.to_diagnostics(),
            "frame": frame.to_dict(),
            "audit": audit_record.to_dict(),
            "module_hashes": {
                "binning_schema_bridge": self.bridge_service.active_config_hash,
                "outage_baseline_fallback": self.fallback_service.active_config_hash,
                "replen_frame_audit": self.audit_service.active_config_hash,
            },
        }

    def backfill_features(
        self,
        payload: Mapping[str, Any],
        *,
        reference_time: str | None = None,
        historical_contract: Mapping[str, Any] | None = None,
        contract_id: str | None = None,
        reconcile_online: bool = False,
    ) -> dict[str, Any]:
        """Historical re-scoring of a payload under the contract effective at reference_time.

        Optionally reconciles the backfilled frame against the live/online frame assembled
        from the same payload, exposing bin and replenishment-urgency-order differences.
        The backfilled audit record is persisted so the original replenishment audit can
        retrieve it by frame_id / contract_fingerprint.
        """
        hist_spec = None
        if historical_contract is not None:
            hist_spec = HistoricalContractSpec(
                schema_version=str(historical_contract.get("schema_version", "v3")),
                velocity_edges=tuple(float(x) for x in historical_contract["velocity_edges"]),
                spoilage_edges=tuple(float(x) for x in historical_contract["spoilage_edges"]),
                shelf_hours_edges=tuple(
                    float(x) for x in historical_contract["shelf_hours_edges"]
                ),
                config_hash=str(historical_contract.get("config_hash", "")),
            )
        result = self.backfill_service.backfill(
            payload,
            reference_time=reference_time,
            historical_contract=hist_spec,
            contract_id=contract_id,
        )
        backfill_audit = self.audit_service.record_frame(
            result.frame, expected_config_hash=result.frame.config_hash
        )
        response: dict[str, Any] = {
            "backfill": result.to_dict(),
            "audit": backfill_audit.to_dict(),
        }
        if reconcile_online:
            online_summary = self.ingest_service.ingest_payload(payload)
            online_frame = self.pit_joiner.assemble_frame(
                ingest_summary=online_summary,
                decision_ts_str=result.reference_time,
            )
            report = reconcile_frames(online_frame, result.frame)
            response["online_frame"] = online_frame.to_dict()
            response["reconciliation"] = report.to_dict()
        return response

    def upgrade_contract(self, payload: Mapping[str, Any]) -> dict[str, Any]:
        """Upgrade (or schedule) a contract via WAL CAS and broadcast config_hash when active."""
        req = ContractPublishRequest.from_dict(payload, default_operator="api")
        transition = self.contract_store.upgrade_contract(req)
        return transition.to_dict()

    def rollback_contract(self, payload: Mapping[str, Any]) -> dict[str, Any]:
        """Roll back active contract via WAL CAS and broadcast config_hash."""
        transition = self.contract_store.rollback_contract(
            target_contract_id=str(payload["target_contract_id"]),
            expected_revision=int(payload["expected_revision"]),
            operator=str(payload.get("operator", "api")),
        )
        return transition.to_dict()


ROUTE_MANIFEST: list[dict[str, str]] = [
    {"method": "GET", "path": "/healthz", "summary": "Service and SQLite WAL liveness"},
    {"method": "GET", "path": "/routes", "summary": "Registered HTTP API route manifest"},
    {
        "method": "POST",
        "path": "/api/v1/replen/features/assemble",
        "summary": "Assemble Point-in-Time replenishment feature frame with fallback and audit",
    },
    {
        "method": "POST",
        "path": "/api/v1/replen/contract/upgrade",
        "summary": "Optimistic-locked contract upgrade with overlap guard and hash broadcast",
    },
    {
        "method": "POST",
        "path": "/api/v1/replen/contract/rollback",
        "summary": "Optimistic-locked contract rollback with hash broadcast",
    },
    {
        "method": "GET",
        "path": "/api/v1/replen/audit/recent",
        "summary": "Query recent frame lineage and fallback ratio audit records",
    },
    {
        "method": "POST",
        "path": "/api/v1/replen/features/backfill",
        "summary": "Re-score history under the contract effective at a decision time and reconcile online",
    },
    {
        "method": "GET",
        "path": "/api/v1/replen/contract/history",
        "summary": "List every persisted contract version (active, scheduled, superseded)",
    },
    {
        "method": "GET",
        "path": "/api/v1/replen/audit/by-fingerprint",
        "summary": "Query frame audit records scored under a specific contract fingerprint",
    },
]


def make_handler(runtime: ReplenPipelineRuntime) -> type[BaseHTTPRequestHandler]:
    """Create a request handler bound to a ReplenPipelineRuntime instance."""

    class ReplenHttpHandler(BaseHTTPRequestHandler):
        server_version = "DarkstoreReplenFeats/0.1"

        def log_message(self, format: str, *args: Any) -> None:
            return

        def _send_json(self, status: int, body: Any) -> None:
            raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def _read_json_body(self) -> dict[str, Any]:
            length = int(self.headers.get("Content-Length", "0"))
            if length <= 0:
                return {}
            raw = self.rfile.read(length)
            data = json.loads(raw.decode("utf-8"))
            if not isinstance(data, dict):
                raise ValueError("Request JSON body must be an object")
            return data

        def do_GET(self) -> None:
            parsed = urlparse(self.path)
            if parsed.path == "/healthz":
                active_contract, rev = runtime.contract_store.current_state()
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "status": "ok",
                        "journal_mode": runtime.db.fetch_wal_mode(),
                        "revision": rev,
                        "active_contract_id": active_contract.contract_id if active_contract else "",
                        "active_config_hash": runtime.bridge_service.active_config_hash,
                    },
                )
                return

            if parsed.path == "/routes":
                self._send_json(HTTPStatus.OK, {"routes": ROUTE_MANIFEST})
                return

            if parsed.path == "/api/v1/replen/audit/recent":
                qs = parse_qs(parsed.query)
                limit = int(qs.get("limit", ["20"])[0])
                records = runtime.audit_service.list_recent(limit=limit)
                summary = runtime.audit_service.summarize_health(limit=limit)
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "summary": summary,
                        "records": [r.to_dict() for r in records],
                    },
                )
                return

            if parsed.path == "/api/v1/replen/contract/history":
                versions = runtime.contract_store.list_contract_history()
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "revision": runtime.contract_store.current_state()[1],
                        "active_config_hash": runtime.bridge_service.active_config_hash,
                        "versions": versions,
                    },
                )
                return

            if parsed.path == "/api/v1/replen/audit/by-fingerprint":
                qs = parse_qs(parsed.query)
                fingerprint = qs.get("fingerprint", [""])[0].strip()
                if not fingerprint:
                    self._send_json(
                        HTTPStatus.BAD_REQUEST,
                        {"error": "fingerprint query parameter is required"},
                    )
                    return
                limit = int(qs.get("limit", ["200"])[0])
                records = runtime.audit_service.list_by_contract_fingerprint(
                    fingerprint, limit=limit
                )
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "contract_fingerprint": fingerprint,
                        "record_count": len(records),
                        "records": [r.to_dict() for r in records],
                    },
                )
                return

            self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Unknown path: {parsed.path}"})

        def do_POST(self) -> None:
            parsed = urlparse(self.path)
            try:
                body = self._read_json_body()
                if parsed.path == "/api/v1/replen/features/assemble":
                    self._send_json(HTTPStatus.OK, runtime.assemble_features(body))
                    return
                if parsed.path == "/api/v1/replen/contract/upgrade":
                    self._send_json(HTTPStatus.OK, runtime.upgrade_contract(body))
                    return
                if parsed.path == "/api/v1/replen/contract/rollback":
                    self._send_json(HTTPStatus.OK, runtime.rollback_contract(body))
                    return
                if parsed.path == "/api/v1/replen/features/backfill":
                    reference_time = body.pop("reference_time", None)
                    historical = body.pop("historical_contract", None)
                    contract_id = body.pop("contract_id", None)
                    reconcile_online = bool(body.pop("reconcile_online", True))
                    payload = body.pop("payload", body)
                    self._send_json(
                        HTTPStatus.OK,
                        runtime.backfill_features(
                            payload,
                            reference_time=reference_time,
                            historical_contract=historical,
                            contract_id=contract_id,
                            reconcile_online=reconcile_online,
                        ),
                    )
                    return
                self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Unknown path: {parsed.path}"})
            except OptimisticRevisionConflict as exc:
                self._send_json(HTTPStatus.CONFLICT, {"error": str(exc), "code": "REVISION_CONFLICT"})
            except ContractOverlapError as exc:
                self._send_json(HTTPStatus.UNPROCESSABLE_ENTITY, {"error": str(exc), "code": "CONTRACT_OVERLAP"})
            except ContractResolutionError as exc:
                self._send_json(HTTPStatus.UNPROCESSABLE_ENTITY, {"error": str(exc), "code": "CONTRACT_UNRESOLVED"})
            except (KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})

    return ReplenHttpHandler


def create_http_server(
    host: str = "0.0.0.0",
    port: int = 8000,
    runtime: ReplenPipelineRuntime | None = None,
) -> ThreadingHTTPServer:
    """Create a configured ThreadingHTTPServer instance."""
    rt = runtime or ReplenPipelineRuntime()
    handler_cls = make_handler(rt)
    return ThreadingHTTPServer((host, port), handler_cls)


def main() -> None:
    """Start the HTTP server using environment host/port settings."""
    host = os.environ.get("REPLEN_HOST", "0.0.0.0")
    port = int(os.environ.get("REPLEN_PORT", "8000"))
    server = create_http_server(host=host, port=port)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()

"""Service facade coordinating contract WAL transactions and multi-module hash broadcasts."""

from __future__ import annotations

from typing import Any, Mapping

from darkstore_replen_feats.binning_schema_bridge.service import (
    BinningSchemaBridgeService,
    build_snapshot_for_contract,
)
from darkstore_replen_feats.binning_schema_bridge.contracts import ContractBindingSnapshot
from darkstore_replen_feats.core.replen_wal_db import ReplenWalDatabase
from darkstore_replen_feats.outage_baseline_fallback.service import OutageBaselineFallbackService
from darkstore_replen_feats.replen_contract_store.contract_wal_store import (
    fetch_active_contract,
    publish_contract_cas,
    rollback_contract_cas,
    row_to_contract_version,
)
from darkstore_replen_feats.replen_contract_store.contracts import (
    ContractPublishRequest,
    ContractTransitionResult,
    ReplenContractVersion,
)
from darkstore_replen_feats.replen_frame_audit.service import ReplenFrameAuditService


class ReplenContractStoreService:
    """Manages WAL contract lifecycle and broadcasts config_hash to downstream services."""

    def __init__(
        self,
        db: ReplenWalDatabase,
        bridge_service: BinningSchemaBridgeService | None = None,
        fallback_service: OutageBaselineFallbackService | None = None,
        audit_service: ReplenFrameAuditService | None = None,
    ) -> None:
        self.db = db
        self.bridge_service = bridge_service
        self.fallback_service = fallback_service
        self.audit_service = audit_service

    def _broadcast_contract(self, contract: ReplenContractVersion) -> tuple[str, ...]:
        targets: list[str] = []
        if self.bridge_service is not None:
            self.bridge_service.bind_contract_snapshot(
                self.snapshot_for_contract(contract)
            )
            targets.append("binning_schema_bridge")
        if self.fallback_service is not None:
            self.fallback_service.notify_contract_hash_changed(contract.config_hash)
            targets.append("outage_baseline_fallback")
        if self.audit_service is not None:
            self.audit_service.bind_active_config_hash(contract.config_hash)
            targets.append("replen_frame_audit")
        return tuple(targets)

    def ensure_seeded_default(
        self,
        defaults_config: Mapping[str, Any],
    ) -> ReplenContractVersion:
        """Seed initial v3 contract into WAL store if revision gate is at 0."""
        active, rev = fetch_active_contract(self.db)
        if active is not None:
            self._broadcast_contract(active)
            return active

        ver = str(defaults_config.get("default_contract_version", "v3")).lower()
        bins = defaults_config.get("bin_definitions", {}).get(ver, {})
        req = ContractPublishRequest(
            contract_id=f"CTR-{ver.upper()}-INIT",
            schema_version=ver,
            effective_from="2026-12-01T00:00:00Z",
            effective_to="2026-12-15T00:00:00Z",
            velocity_edges=tuple(float(x) for x in bins.get("velocity_edges", (0.0, 2.5, 8.0, 20.0, 45.0, 90.0))),
            spoilage_edges=tuple(float(x) for x in bins.get("spoilage_edges", (0.0, 0.015, 0.045, 0.10, 0.22, 0.45))),
            shelf_hours_edges=tuple(float(x) for x in bins.get("shelf_hours_edges", (0.0, 4.0, 12.0, 30.0, 60.0, 120.0))),
            expected_revision=rev,
            operator="bootstrap",
        )
        contract, _, _ = publish_contract_cas(self.db, req)
        self._broadcast_contract(contract)
        return contract

    def current_state(self) -> tuple[ReplenContractVersion | None, int]:
        """Return currently active contract and gate revision."""
        return fetch_active_contract(self.db)

    def upgrade_contract(
        self,
        req: ContractPublishRequest,
    ) -> ContractTransitionResult:
        """Publish and activate a new contract version and broadcast config_hash.

        When ``req.activate_now`` is False the version is stored as ``scheduled`` (for a
        future effective window) and *no* downstream module is re-bound: online binning
        deliberately keeps the pre-existing contract until the scheduled version is
        activated, so a not-yet-effective contract can never change live bins.
        """
        contract, prev_rev, new_rev = publish_contract_cas(self.db, req)
        if req.activate_now:
            targets = self._broadcast_contract(contract)
        else:
            targets = ()
        return ContractTransitionResult(
            action="upgrade" if req.activate_now else "schedule",
            active_contract=contract,
            previous_revision=prev_rev,
            new_revision=new_rev,
            broadcast_targets=targets,
        )

    def rollback_contract(
        self,
        target_contract_id: str,
        expected_revision: int,
        operator: str = "system",
    ) -> ContractTransitionResult:
        """Roll back active contract to an existing version and broadcast config_hash."""
        contract, prev_rev, new_rev = rollback_contract_cas(
            self.db,
            target_contract_id=target_contract_id,
            expected_revision=expected_revision,
            operator=operator,
        )
        targets = self._broadcast_contract(contract)
        return ContractTransitionResult(
            action="rollback",
            active_contract=contract,
            previous_revision=prev_rev,
            new_revision=new_rev,
            broadcast_targets=targets,
        )

    def list_contract_history(self) -> list[dict[str, Any]]:
        """List all persisted contract versions ordered by revision."""
        with self.db.read_conn() as conn:
            rows = conn.execute(
                """
                SELECT contract_id, schema_version, revision, effective_from,
                       effective_to, config_hash, status, created_at
                FROM replen_contract_versions
                ORDER BY revision ASC
                """
            ).fetchall()
        return [dict(row) for row in rows]

    def list_contract_versions(
        self,
        include_statuses: tuple[str, ...] | None = None,
    ) -> list[ReplenContractVersion]:
        """Return full contract version records (not just summaries), filtered by status.

        Backfill uses this to reconstruct the exact bin edges of every historical contract
        even after it has been superseded or rolled back.
        """
        sql = (
            "SELECT * FROM replen_contract_versions"
            + (
                " WHERE status IN ({})".format(",".join("?" for _ in include_statuses))
                if include_statuses
                else ""
            )
            + " ORDER BY revision ASC"
        )
        params: tuple[Any, ...] = tuple(include_statuses) if include_statuses else ()
        with self.db.read_conn() as conn:
            rows = conn.execute(sql, params).fetchall()
        return [row_to_contract_version(row) for row in rows]

    def snapshot_for_contract(
        self,
        contract: ReplenContractVersion,
    ) -> ContractBindingSnapshot:
        """Build the immutable binning snapshot implied by a stored contract version."""
        aliases = None
        if self.bridge_service is not None:
            aliases = self.bridge_service.defaults_config.get("column_aliases")
        return build_snapshot_for_contract(
            schema_version=contract.schema_version,
            config_hash=contract.config_hash,
            velocity_edges=contract.velocity_edges,
            spoilage_edges=contract.spoilage_edges,
            shelf_hours_edges=contract.shelf_hours_edges,
            aliases=aliases,
        )

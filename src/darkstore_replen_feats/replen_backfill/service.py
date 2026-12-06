"""Historical replenishment backfill, contract reconstruction, and online reconciliation.

This module answers the operational questions raised by a bin-edge change:

* Which bin contract was actually in force at a given ``decision_ts``? The contract store
  keeps every version (including *scheduled* future ones) in SQLite; ``resolve_effective_contract``
  picks the one whose half-open ``[effective_from, effective_to)`` window contains the decision
  time, falling back to the highest-revision version whose window has started.
* Re-running history with that historical contract reproduces the old bin indices, urgency
  scores and row signatures so they can be reconciled line by line against the live contract.
* A scheduled-but-not-yet-effective contract must *not* change online bins: it is stored as
  ``scheduled`` and never broadcast, so live assembly keeps the pre-existing contract.

Every backfilled frame carries ``contract_fingerprint`` plus per-row ``bin_indices`` so the
audit ledger and the original replenishment audit can verify which contract scored a row.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from typing import Any, Mapping, Sequence

from darkstore_replen_feats.binning_schema_bridge.contracts import (
    ContractBindingSnapshot,
    compute_contract_fingerprint,
)
from darkstore_replen_feats.binning_schema_bridge.service import (
    BinningSchemaBridgeService,
    build_snapshot_for_contract,
)
from darkstore_replen_feats.point_in_time_joiner.contracts import (
    AssembledFeatureFrame,
    AssembledFeatureRow,
)
from darkstore_replen_feats.point_in_time_joiner.service import PointInTimeJoinerService
from darkstore_replen_feats.replen_contract_store.contracts import (
    ReplenContractVersion,
    parse_contract_iso,
)
from darkstore_replen_feats.replen_contract_store.service import ReplenContractStoreService
from darkstore_replen_feats.sku_velocity_ingest.service import SkuVelocityIngestService


class ContractResolutionError(LookupError):
    """Raised when no contract version can be resolved for a backfill decision time."""


@dataclass(frozen=True)
class HistoricalContractSpec:
    """Explicit historical bin contract used to reproduce a past scoring run.

    Supply this when the original contract row has aged out of SQLite or when backfilling
    against a contract that was never captured in the store (e.g. an offline snapshot).
    """

    schema_version: str
    velocity_edges: tuple[float, ...]
    spoilage_edges: tuple[float, ...]
    shelf_hours_edges: tuple[float, ...]
    config_hash: str = ""

    def to_snapshot(self) -> ContractBindingSnapshot:
        """Build the immutable snapshot for this explicit historical contract."""
        fingerprint = compute_contract_fingerprint(
            schema_version=self.schema_version,
            velocity_edges=self.velocity_edges,
            spoilage_edges=self.spoilage_edges,
            shelf_hours_edges=self.shelf_hours_edges,
        )
        return build_snapshot_for_contract(
            schema_version=self.schema_version,
            config_hash=self.config_hash or fingerprint,
            velocity_edges=self.velocity_edges,
            spoilage_edges=self.spoilage_edges,
            shelf_hours_edges=self.shelf_hours_edges,
        )


@dataclass(frozen=True)
class ContractResolution:
    """Outcome of resolving the contract that governs a decision time."""

    decision_ts: str
    snapshot: ContractBindingSnapshot
    contract: ReplenContractVersion | None
    matched_window: bool
    window: tuple[str, str] = ("", "")
    fallback_reason: str = ""
    diagnosis: tuple[str, ...] = field(default_factory=tuple)

    @property
    def config_hash(self) -> str:
        return self.snapshot.config_hash

    @property
    def contract_fingerprint(self) -> str:
        return self.snapshot.contract_fingerprint()

    def to_dict(self) -> dict[str, Any]:
        """Serialize resolution metadata for operators and audit trails."""
        return {
            "decision_ts": self.decision_ts,
            "config_hash": self.config_hash,
            "contract_fingerprint": self.contract_fingerprint,
            "contract_id": self.contract.contract_id if self.contract else "",
            "contract_revision": self.contract.revision if self.contract else None,
            "matched_window": self.matched_window,
            "window": {"effective_from": self.window[0], "effective_to": self.window[1]},
            "fallback_reason": self.fallback_reason,
            "diagnosis": list(self.diagnosis),
        }


def _urgency_ranks(
    rows: Sequence[AssembledFeatureRow],
) -> dict[tuple[str, str], int]:
    """Rank rows 1..N by descending urgency, tie-broken deterministically by (store, sku)."""
    ordered = sorted(
        rows,
        key=lambda r: (-r.replen_urgency_score, r.darkstore_id, r.sku_id),
    )
    return {(r.darkstore_id, r.sku_id): idx + 1 for idx, r in enumerate(ordered)}


@dataclass(frozen=True)
class RowReconciliation:
    """Signed diff between a row scored online and the same row scored historically."""

    darkstore_id: str
    sku_id: str
    online_config_hash: str
    online_contract_fingerprint: str
    backfill_config_hash: str
    backfill_contract_fingerprint: str
    online_bins: dict[str, int]
    backfill_bins: dict[str, int]
    online_urgency: float
    backfill_urgency: float
    bins_changed: tuple[str, ...]
    urgency_delta: float
    urgency_rank_online: int
    urgency_rank_backfill: int
    urgency_rank_shifted: bool
    bins_match: bool
    urgency_match: bool

    def to_dict(self) -> dict[str, Any]:
        """Serialize row-level reconciliation for export."""
        return {
            "darkstore_id": self.darkstore_id,
            "sku_id": self.sku_id,
            "online_config_hash": self.online_config_hash,
            "online_contract_fingerprint": self.online_contract_fingerprint,
            "backfill_config_hash": self.backfill_config_hash,
            "backfill_contract_fingerprint": self.backfill_contract_fingerprint,
            "online_bins": dict(sorted(self.online_bins.items())),
            "backfill_bins": dict(sorted(self.backfill_bins.items())),
            "online_urgency": round(self.online_urgency, 6),
            "backfill_urgency": round(self.backfill_urgency, 6),
            "bins_changed": list(self.bins_changed),
            "urgency_delta": round(self.urgency_delta, 6),
            "urgency_rank_online": self.urgency_rank_online,
            "urgency_rank_backfill": self.urgency_rank_backfill,
            "urgency_rank_shifted": self.urgency_rank_shifted,
            "bins_match": self.bins_match,
            "urgency_match": self.urgency_match,
        }


@dataclass(frozen=True)
class ReconciliationReport:
    """Aggregate reconciliation of one online frame against its historical re-scoring."""

    decision_ts: str
    online_contract_fingerprint: str
    backfill_contract_fingerprint: str
    contracts_identical: bool
    row_count: int
    bins_match: bool
    urgency_match: bool
    rows: tuple[RowReconciliation, ...]
    rows_only_in_online: tuple[str, ...] = ()
    rows_only_in_backfill: tuple[str, ...] = ()
    replenishment_order_online: tuple[str, ...] = ()
    replenishment_order_backfill: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        """Serialize reconciliation for CLI/API and continue-on-check tooling."""
        return {
            "decision_ts": self.decision_ts,
            "online_contract_fingerprint": self.online_contract_fingerprint,
            "backfill_contract_fingerprint": self.backfill_contract_fingerprint,
            "contracts_identical": self.contracts_identical,
            "row_count": self.row_count,
            "bins_match": self.bins_match,
            "urgency_match": self.urgency_match,
            "replenishment_order_online": list(self.replenishment_order_online),
            "replenishment_order_backfill": list(self.replenishment_order_backfill),
            "order_shifted": self.replenishment_order_online
            != self.replenishment_order_backfill,
            "rows_only_in_online": list(self.rows_only_in_online),
            "rows_only_in_backfill": list(self.rows_only_in_backfill),
            "rows": [r.to_dict() for r in self.rows],
        }


def resolve_effective_contract(
    store: ReplenContractStoreService,
    decision_ts: str,
    *,
    include_scheduled: bool = True,
) -> ContractResolution:
    """Resolve the contract whose effective window contains ``decision_ts``.

    Ordering: prefer a version whose half-open window strictly contains the decision time
    (choosing the highest revision when several overlap, which the store forbids but older
    data may still contain). Otherwise fall back to the highest revision whose window has
    already started, then to the currently active contract, reporting why.
    """
    decision_dt = parse_contract_iso(decision_ts)
    statuses = (
        ("active", "scheduled", "superseded", "rolled_back")
        if include_scheduled
        else ("active", "superseded", "rolled_back")
    )
    versions = store.list_contract_versions(include_statuses=statuses)
    window_matches: list[ReplenContractVersion] = []
    started: list[ReplenContractVersion] = []
    for ver in versions:
        try:
            start = parse_contract_iso(ver.effective_from)
            end = parse_contract_iso(ver.effective_to)
        except ValueError:
            continue
        if start <= decision_dt < end:
            window_matches.append(ver)
        if start <= decision_dt:
            started.append(ver)

    if window_matches:
        chosen = max(window_matches, key=lambda v: v.revision)
        return ContractResolution(
            decision_ts=decision_ts,
            snapshot=store.snapshot_for_contract(chosen),
            contract=chosen,
            matched_window=True,
            window=(chosen.effective_from, chosen.effective_to),
        )

    if started:
        chosen = max(started, key=lambda v: v.revision)
        return ContractResolution(
            decision_ts=decision_ts,
            snapshot=store.snapshot_for_contract(chosen),
            contract=chosen,
            matched_window=False,
            window=(chosen.effective_from, chosen.effective_to),
            fallback_reason="no_window_contains_decision_ts_highest_started_revision",
            diagnosis=("DECISION_TS_AFTER_KNOWN_WINDOWS",),
        )

    active, _ = store.current_state()
    if active is None:
        raise ContractResolutionError(
            f"No contract version available to backfill decision_ts={decision_ts}"
        )
    return ContractResolution(
        decision_ts=decision_ts,
        snapshot=store.snapshot_for_contract(active),
        contract=active,
        matched_window=False,
        window=(active.effective_from, active.effective_to),
        fallback_reason="no_window_matched_fell_back_to_active_contract",
        diagnosis=("DECISION_TS_BEFORE_FIRST_WINDOW", "BACKFILL_SCORED_WITH_ACTIVE_CONTRACT"),
    )


@dataclass(frozen=True)
class BackfillResult:
    """A historical frame plus the contract resolution that produced it."""

    frame: AssembledFeatureFrame
    resolution: ContractResolution
    reference_time: str
    is_historical: bool
    verification: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """Serialize frame + resolution metadata + self-verification."""
        return {
            "reference_time": self.reference_time,
            "is_historical": self.is_historical,
            "resolution": self.resolution.to_dict(),
            "verification": dict(self.verification),
            "frame": self.frame.to_dict(),
        }


class HistoricalBackfillService:
    """Re-scores historical event windows under a chosen/pinned contract version."""

    def __init__(
        self,
        ingest_service: SkuVelocityIngestService,
        pit_service: PointInTimeJoinerService,
        contract_store: ReplenContractStoreService,
        bridge_service: BinningSchemaBridgeService,
    ) -> None:
        self.ingest_service = ingest_service
        self.pit_service = pit_service
        self.contract_store = contract_store
        self.bridge_service = bridge_service

    def resolve_contract(self, decision_ts: str) -> ContractResolution:
        """Resolve the contract that was effective at ``decision_ts``."""
        return resolve_effective_contract(self.contract_store, decision_ts)

    def _resolution_for_contract_id(
        self,
        contract_id: str,
        decision_ts: str,
    ) -> ContractResolution:
        for ver in self.contract_store.list_contract_versions():
            if ver.contract_id == contract_id:
                return ContractResolution(
                    decision_ts=decision_ts,
                    snapshot=self.contract_store.snapshot_for_contract(ver),
                    contract=ver,
                    matched_window=False,
                    window=(ver.effective_from, ver.effective_to),
                    fallback_reason="explicit_contract_id_override",
                    diagnosis=("BACKFILL_EXPLICIT_CONTRACT_ID",),
                )
        raise ContractResolutionError(f"Unknown contract_id for backfill: {contract_id}")

    def backfill(
        self,
        payload: Mapping[str, Any],
        reference_time: str | None = None,
        *,
        historical_contract: HistoricalContractSpec | None = None,
        contract_id: str | None = None,
        resolution: ContractResolution | None = None,
    ) -> BackfillResult:
        """Re-assemble a payload's window using a historical contract snapshot.

        The scored frame is guaranteed to use *one* contract for every row, independent of
        whatever contract the live bridge currently holds. Precedence: explicit
        ``resolution`` > ``historical_contract`` > ``contract_id`` > effective contract at
        ``reference_time`` (default: payload decision_ts) resolved from the store.
        """
        decision_ts = str(
            reference_time
            or payload.get("decision_ts")
            or payload.get("window_end")
            or ""
        )
        if not decision_ts:
            preview = self.ingest_service.ingest_payload(payload)
            decision_ts = preview.window.end_ts.strftime("%Y-%m-%dT%H:%M:%SZ")

        if resolution is None:
            if historical_contract is not None:
                resolution = ContractResolution(
                    decision_ts=decision_ts,
                    snapshot=historical_contract.to_snapshot(),
                    contract=None,
                    matched_window=False,
                    fallback_reason="explicit_historical_contract",
                    diagnosis=("BACKFILL_EXPLICIT_CONTRACT",),
                )
            elif contract_id is not None:
                resolution = self._resolution_for_contract_id(contract_id, decision_ts)
            else:
                resolution = self.resolve_contract(decision_ts)

        ingest_summary = self.ingest_service.ingest_payload(payload)
        frame = self.pit_service.assemble_frame_with_snapshot(
            ingest_summary=ingest_summary,
            decision_ts_str=decision_ts,
            snapshot=resolution.snapshot,
        )
        is_historical = (
            resolution.snapshot.config_hash != self.bridge_service.active_config_hash
            or not resolution.matched_window
        )
        verification = verify_frame_against_snapshot(frame, resolution.snapshot)
        return BackfillResult(
            frame=frame,
            resolution=resolution,
            reference_time=decision_ts,
            is_historical=is_historical,
            verification=verification,
        )


def reconcile_frames(
    online_frame: AssembledFeatureFrame,
    backfill_frame: AssembledFeatureFrame,
    *,
    urgency_tolerance: float = 1e-6,
) -> ReconciliationReport:
    """Reconcile an online frame against a backfilled frame row-by-row.

    Reports per-row bin differences, urgency deltas and *replenishment order* changes
    (``urgency_rank_shifted``), whole-frame booleans, and ``contracts_identical`` (same
    ``contract_fingerprint`` on both frames). ``bins_match``/``urgency_match`` are the
    concrete value comparison; when ``contracts_identical`` is True but values differ,
    the frame was mutated or the fingerprint no longer covers its inputs (a bug, not drift).
    """
    online_by_id = {(r.darkstore_id, r.sku_id): r for r in online_frame.rows}
    back_by_id = {(r.darkstore_id, r.sku_id): r for r in backfill_frame.rows}
    online_ranks = _urgency_ranks(online_frame.rows)
    back_ranks = _urgency_ranks(backfill_frame.rows)

    rows: list[RowReconciliation] = []
    for key in sorted(set(online_by_id) & set(back_by_id)):
        on = online_by_id[key]
        bk = back_by_id[key]
        changed = tuple(
            name
            for name in sorted(set(on.bin_indices) | set(bk.bin_indices))
            if on.bin_indices.get(name) != bk.bin_indices.get(name)
        )
        rows.append(
            RowReconciliation(
                darkstore_id=on.darkstore_id,
                sku_id=on.sku_id,
                online_config_hash=on.config_hash,
                online_contract_fingerprint=online_frame.contract_fingerprint,
                backfill_config_hash=bk.config_hash,
                backfill_contract_fingerprint=backfill_frame.contract_fingerprint,
                online_bins=dict(on.bin_indices),
                backfill_bins=dict(bk.bin_indices),
                online_urgency=on.replen_urgency_score,
                backfill_urgency=bk.replen_urgency_score,
                bins_changed=changed,
                urgency_delta=bk.replen_urgency_score - on.replen_urgency_score,
                urgency_rank_online=online_ranks.get(key, 0),
                urgency_rank_backfill=back_ranks.get(key, 0),
                urgency_rank_shifted=online_ranks.get(key) != back_ranks.get(key),
                bins_match=not changed,
                urgency_match=abs(on.replen_urgency_score - bk.replen_urgency_score)
                <= urgency_tolerance,
            )
        )

    only_online = tuple(
        f"{k[0]}|{k[1]}" for k in sorted(set(online_by_id) - set(back_by_id))
    )
    only_back = tuple(
        f"{k[0]}|{k[1]}" for k in sorted(set(back_by_id) - set(online_by_id))
    )
    contracts_identical = bool(online_frame.contract_fingerprint) and (
        online_frame.contract_fingerprint == backfill_frame.contract_fingerprint
    )
    rows_align = not only_online and not only_back

    def _order(frame: AssembledFeatureFrame) -> tuple[str, ...]:
        ranks = _urgency_ranks(frame.rows)
        ordered = sorted(ranks, key=lambda k: ranks[k])
        return tuple(f"{k[0]}|{k[1]}" for k in ordered)

    return ReconciliationReport(
        decision_ts=online_frame.decision_ts,
        online_contract_fingerprint=online_frame.contract_fingerprint,
        backfill_contract_fingerprint=backfill_frame.contract_fingerprint,
        contracts_identical=contracts_identical,
        row_count=len(rows),
        bins_match=rows_align and all(r.bins_match for r in rows),
        urgency_match=rows_align and all(r.urgency_match for r in rows),
        rows=tuple(rows),
        rows_only_in_online=only_online,
        rows_only_in_backfill=only_back,
        replenishment_order_online=_order(online_frame),
        replenishment_order_backfill=_order(backfill_frame),
    )


def frame_row_signatures(frame: AssembledFeatureFrame) -> tuple[str, ...]:
    """Return the ordered row signature hashes of a frame (for byte-level replay checks)."""
    return tuple(r.signature_hash() for r in frame.rows)


def frame_digest(frame: AssembledFeatureFrame) -> str:
    """Stable digest of a whole frame (contract fingerprint + row signatures)."""
    body = "|".join(
        [frame.contract_fingerprint, frame.decision_ts, *frame_row_signatures(frame)]
    )
    return hashlib.sha256(body.encode("utf-8")).hexdigest()[:16]


def verify_frame_against_snapshot(
    frame: AssembledFeatureFrame,
    snapshot: ContractBindingSnapshot,
    *,
    urgency_tolerance: float = 1e-6,
) -> dict[str, Any]:
    """Independently re-derive bins + urgency from a snapshot and verify a frame.

    This is the "contract-fingerprint check" an operator runs after a backfill lands: it
    re-bins every row's ``canonical_metrics`` and re-scores urgency with the same formula,
    then compares against what the frame recorded. A non-empty ``mismatches`` list means the
    frame's bins/urgency do not correspond to the claimed contract (or someone hand-edited it).
    """
    from darkstore_replen_feats.binning_schema_bridge.schema_bridge import (
        assign_bins_for_snapshot,
    )
    from darkstore_replen_feats.point_in_time_joiner.pit_joiner import (
        compute_replen_urgency_score,
    )

    fingerprint = snapshot.contract_fingerprint()
    mismatches: list[dict[str, Any]] = []
    for row in frame.rows:
        derived_bins = assign_bins_for_snapshot(row.canonical_metrics, snapshot)
        derived_urgency = compute_replen_urgency_score(row.canonical_metrics, derived_bins)
        bins_ok = derived_bins == row.bin_indices
        urgency_ok = abs(derived_urgency - row.replen_urgency_score) <= urgency_tolerance
        hash_ok = row.config_hash == snapshot.config_hash
        if not (bins_ok and urgency_ok and hash_ok):
            mismatches.append(
                {
                    "darkstore_id": row.darkstore_id,
                    "sku_id": row.sku_id,
                    "bins_ok": bins_ok,
                    "urgency_ok": urgency_ok,
                    "config_hash_ok": hash_ok,
                    "derived_bins": derived_bins,
                    "recorded_bins": dict(row.bin_indices),
                    "derived_urgency": round(derived_urgency, 6),
                    "recorded_urgency": round(row.replen_urgency_score, 6),
                }
            )
    fingerprint_ok = frame.contract_fingerprint == fingerprint
    return {
        "contract_fingerprint": fingerprint,
        "frame_fingerprint": frame.contract_fingerprint,
        "fingerprint_ok": fingerprint_ok,
        "row_count": len(frame.rows),
        "verified": fingerprint_ok and not mismatches,
        "mismatches": mismatches,
    }

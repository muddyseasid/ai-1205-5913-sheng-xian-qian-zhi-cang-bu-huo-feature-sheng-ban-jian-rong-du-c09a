"""Service facade orchestrating Point-in-Time darkstore replenishment feature assembly."""

from __future__ import annotations

import hashlib
from typing import Mapping, Sequence

from darkstore_replen_feats.binning_schema_bridge.contracts import ContractBindingSnapshot
from darkstore_replen_feats.binning_schema_bridge.service import BinningSchemaBridgeService
from darkstore_replen_feats.outage_baseline_fallback.service import OutageBaselineFallbackService
from darkstore_replen_feats.point_in_time_joiner.contracts import (
    AssembledFeatureFrame,
    AssembledFeatureRow,
    PitCutoffViolationSummary,
)
from darkstore_replen_feats.point_in_time_joiner.pit_joiner import (
    assemble_isolated_target_row,
    filter_events_before_cutoff,
)
from darkstore_replen_feats.sku_velocity_ingest.contracts import (
    IngestBatchSummary,
    ReplenTargetSpec,
    SkuVelocityEvent,
    parse_utc_timestamp,
)
from darkstore_replen_feats.sku_velocity_ingest.service import SkuVelocityIngestService
from darkstore_replen_feats.welford_scaler_ops.service import WelfordScalerService


class PointInTimeJoinerService:
    """Assembles batch-invariant Point-in-Time feature frames across darkstore targets."""

    def __init__(
        self,
        ingest_service: SkuVelocityIngestService,
        bridge_service: BinningSchemaBridgeService,
        welford_service: WelfordScalerService,
        fallback_service: OutageBaselineFallbackService,
    ) -> None:
        self.ingest_service = ingest_service
        self.bridge_service = bridge_service
        self.welford_service = welford_service
        self.fallback_service = fallback_service

    def assemble_frame(
        self,
        ingest_summary: IngestBatchSummary,
        decision_ts_str: str,
        explicit_events: Sequence[SkuVelocityEvent] | None = None,
        explicit_targets: Sequence[ReplenTargetSpec] | None = None,
    ) -> AssembledFeatureFrame:
        """Assemble a full replenishment feature frame strictly up to decision_ts.

        The whole batch runs under one pinned contract snapshot, so concurrent version
        switches cannot leak into a half-assembled frame.
        """
        with self.bridge_service.pinned_snapshot() as snapshot:
            return self._assemble_frame(
                ingest_summary=ingest_summary,
                decision_ts_str=decision_ts_str,
                snapshot=snapshot,
                explicit_events=explicit_events,
                explicit_targets=explicit_targets,
            )

    def assemble_frame_with_snapshot(
        self,
        ingest_summary: IngestBatchSummary,
        decision_ts_str: str,
        snapshot: ContractBindingSnapshot,
        explicit_events: Sequence[SkuVelocityEvent] | None = None,
        explicit_targets: Sequence[ReplenTargetSpec] | None = None,
    ) -> AssembledFeatureFrame:
        """Assemble a frame under an explicitly supplied contract snapshot.

        Used by historical backfill: every row, bin index, urgency score and the frame
        fingerprint derive from ``snapshot`` only, irrespective of the live bridge state.
        """
        return self._assemble_frame(
            ingest_summary=ingest_summary,
            decision_ts_str=decision_ts_str,
            snapshot=snapshot,
            explicit_events=explicit_events,
            explicit_targets=explicit_targets,
        )

    def _assemble_frame(
        self,
        ingest_summary: IngestBatchSummary,
        decision_ts_str: str,
        snapshot: ContractBindingSnapshot,
        explicit_events: Sequence[SkuVelocityEvent] | None,
        explicit_targets: Sequence[ReplenTargetSpec] | None,
    ) -> AssembledFeatureFrame:
        decision_dt = parse_utc_timestamp(decision_ts_str)
        candidate_events = (
            list(explicit_events)
            if explicit_events is not None
            else list(ingest_summary.accepted_events)
        )
        targets = (
            tuple(explicit_targets)
            if explicit_targets is not None
            else self.ingest_service.resolve_targets(ingest_summary)
        )
        grouped = self.ingest_service.group_events_by_entity(candidate_events)

        past_all, future_all = filter_events_before_cutoff(candidate_events, decision_dt)
        rows: list[AssembledFeatureRow] = []
        for target in targets:
            entity_events = grouped.get(target.entity_key(), ())
            heartbeat = ingest_summary.heartbeats.get(target.darkstore_id)
            row = assemble_isolated_target_row(
                target=target,
                entity_events=entity_events,
                decision_ts=decision_dt,
                heartbeat=heartbeat,
                bridge_service=self.bridge_service,
                welford_service=self.welford_service,
                fallback_service=self.fallback_service,
                snapshot=snapshot,
            )
            rows.append(row)

        active_hash = snapshot.config_hash
        contract_ver = snapshot.schema_version
        frame_seed = f"{decision_dt.isoformat()}|{active_hash}|{len(rows)}|{','.join(r.sku_id for r in rows)}"
        frame_id = "FRM-" + hashlib.sha256(frame_seed.encode("utf-8")).hexdigest()[:12].upper()

        pit_summary = PitCutoffViolationSummary(
            decision_ts=decision_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
            total_candidate_events=len(candidate_events),
            accepted_before_cutoff=len(past_all),
            dropped_future_leak_events=len(future_all),
            quarantined_event_ids=tuple(ev.event_id for ev in future_all),
        )
        return AssembledFeatureFrame(
            frame_id=frame_id,
            decision_ts=pit_summary.decision_ts,
            contract_version=contract_ver,
            config_hash=active_hash,
            rows=tuple(rows),
            pit_summary=pit_summary,
            contract_fingerprint=snapshot.contract_fingerprint(),
        )

    def assemble_single_target(
        self,
        target: ReplenTargetSpec,
        entity_events: Sequence[SkuVelocityEvent],
        decision_ts_str: str,
        heartbeats: Mapping[str, object] | None = None,
    ) -> AssembledFeatureRow:
        """Assemble a single darkstore-SKU row independently for batch=1 invariance checks."""
        with self.bridge_service.pinned_snapshot() as snapshot:
            decision_dt = parse_utc_timestamp(decision_ts_str)
            hb = (heartbeats or {}).get(target.darkstore_id)
            return assemble_isolated_target_row(
                target=target,
                entity_events=entity_events,
                decision_ts=decision_dt,
                heartbeat=hb,  # type: ignore[arg-type]
                bridge_service=self.bridge_service,
                welford_service=self.welford_service,
                fallback_service=self.fallback_service,
                snapshot=snapshot,
            )

"""Service entrypoint for darkstore SKU velocity stream ingestion."""

from __future__ import annotations

from collections import defaultdict
from datetime import timedelta
from typing import Any, Mapping, Sequence

from darkstore_replen_feats.sku_velocity_ingest.contracts import (
    DarkstoreHeartbeat,
    IngestBatchSummary,
    ReplenTargetSpec,
    SkuVelocityEvent,
    WindowBounds,
    parse_utc_timestamp,
)
from darkstore_replen_feats.sku_velocity_ingest.velocity_parser import slice_velocity_events


class SkuVelocityIngestService:
    """Facade for parsing, slicing, and grouping darkstore SKU velocity batches."""

    def __init__(self, default_window_seconds: int = 3600) -> None:
        if default_window_seconds <= 0:
            raise ValueError("default_window_seconds must be positive")
        self.default_window_seconds = default_window_seconds

    def build_window(
        self,
        window_start: str | None,
        window_end: str | None,
        decision_ts: str | None = None,
    ) -> WindowBounds:
        """Construct a half-open [start, end) window from explicit bounds or decision_ts."""
        if window_end:
            end_dt = parse_utc_timestamp(window_end)
        elif decision_ts:
            end_dt = parse_utc_timestamp(decision_ts)
        else:
            raise ValueError("Either window_end or decision_ts is required")

        if window_start:
            start_dt = parse_utc_timestamp(window_start)
        else:
            start_dt = end_dt - timedelta(seconds=self.default_window_seconds)
        return WindowBounds(start_ts=start_dt, end_ts=end_dt)

    def ingest_payload(self, payload: Mapping[str, Any]) -> IngestBatchSummary:
        """Ingest a complete JSON stream payload containing events, heartbeats, and targets."""
        window = self.build_window(
            window_start=payload.get("window_start"),
            window_end=payload.get("window_end"),
            decision_ts=payload.get("decision_ts"),
        )
        raw_events = payload.get("events") or ()
        raw_heartbeats = payload.get("heartbeats") or ()
        raw_targets = payload.get("targets") or ()
        return slice_velocity_events(
            raw_events=raw_events,
            window=window,
            raw_heartbeats=raw_heartbeats,
            raw_targets=raw_targets,
        )

    def group_events_by_entity(
        self,
        events: Sequence[SkuVelocityEvent],
    ) -> dict[tuple[str, str], list[SkuVelocityEvent]]:
        """Group accepted events by (darkstore_id, sku_id) in chronological order."""
        grouped: dict[tuple[str, str], list[SkuVelocityEvent]] = defaultdict(list)
        for ev in events:
            grouped[(ev.darkstore_id, ev.sku_id)].append(ev)
        for items in grouped.values():
            items.sort(key=lambda item: (item.event_ts, item.event_id))
        return dict(grouped)

    def resolve_targets(
        self,
        summary: IngestBatchSummary,
    ) -> tuple[ReplenTargetSpec, ...]:
        """Return explicit targets or infer unique targets from accepted events."""
        if summary.targets:
            return summary.targets
        inferred: list[ReplenTargetSpec] = []
        seen: set[tuple[str, str]] = set()
        for ev in summary.accepted_events:
            key = (ev.darkstore_id, ev.sku_id)
            if key in seen:
                continue
            seen.add(key)
            inferred.append(
                ReplenTargetSpec(
                    darkstore_id=ev.darkstore_id,
                    city_region=ev.city_region,
                    sku_id=ev.sku_id,
                    sku_category=ev.sku_category,
                    temp_zone=ev.temp_zone,
                )
            )
        return tuple(inferred)

    def heartbeat_lag_report(
        self,
        heartbeats: Mapping[str, DarkstoreHeartbeat],
    ) -> dict[str, float]:
        """Extract store heartbeat silence lag in seconds keyed by darkstore_id."""
        return {store_id: hb.lag_seconds for store_id, hb in sorted(heartbeats.items())}

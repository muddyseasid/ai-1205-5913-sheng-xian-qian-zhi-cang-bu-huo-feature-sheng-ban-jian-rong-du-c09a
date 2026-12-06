"""Stream event parser implementing half-open [start, end) slicing and empty-batch guards."""

from __future__ import annotations

import math
from datetime import datetime
from typing import Any, Mapping, Sequence

from darkstore_replen_feats.sku_velocity_ingest.contracts import (
    VALID_TEMP_ZONES,
    DarkstoreHeartbeat,
    IngestBatchSummary,
    ReplenTargetSpec,
    SkuVelocityEvent,
    WindowBounds,
    parse_utc_timestamp,
)


def sanitize_numeric_metrics(raw_metrics: Any) -> dict[str, float] | None:
    """Validate and convert raw metric mappings to finite floats."""
    if not isinstance(raw_metrics, Mapping) or not raw_metrics:
        return None
    cleaned: dict[str, float] = {}
    for key, val in raw_metrics.items():
        if not isinstance(key, str) or not key.strip():
            continue
        if isinstance(val, bool):
            return None
        try:
            num = float(val)
        except (TypeError, ValueError):
            return None
        if not math.isfinite(num):
            return None
        if key in {"qty_sold_1h", "rolling_unit_velocity", "net_velocity_units_hr", "on_hand", "avail_stock", "sellable_stock_qty"} and num < 0.0:
            num = 0.0
        if key in {"waste_ratio", "shrink_rate", "spoilage_loss_rate"}:
            num = min(1.0, max(0.0, num))
        cleaned[key.strip()] = num
    return cleaned if cleaned else None


def parse_heartbeat_records(
    raw_heartbeats: Sequence[Mapping[str, Any]],
    reference_ts: datetime,
) -> dict[str, DarkstoreHeartbeat]:
    """Parse darkstore heartbeat entries and compute silence lag against reference_ts."""
    parsed: dict[str, DarkstoreHeartbeat] = {}
    for item in raw_heartbeats:
        if not isinstance(item, Mapping):
            continue
        store_id = str(item.get("darkstore_id", "")).strip()
        region = str(item.get("city_region", "")).strip()
        hb_raw = item.get("last_heartbeat_ts")
        if not store_id or not region or not hb_raw:
            continue
        try:
            hb_ts = parse_utc_timestamp(hb_raw)
        except (TypeError, ValueError):
            continue
        lag_sec = max(0.0, (reference_ts - hb_ts).total_seconds())
        status = str(item.get("stream_status", "unknown")).strip().lower() or "unknown"
        parsed[store_id] = DarkstoreHeartbeat(
            darkstore_id=store_id,
            city_region=region,
            last_heartbeat_ts=hb_ts,
            stream_status=status,
            lag_seconds=lag_sec,
        )
    return parsed


def parse_target_specs(raw_targets: Sequence[Mapping[str, Any]]) -> tuple[ReplenTargetSpec, ...]:
    """Parse requested darkstore-SKU targets and drop malformed rows."""
    specs: list[ReplenTargetSpec] = []
    seen_keys: set[tuple[str, str]] = set()
    for row in raw_targets:
        if not isinstance(row, Mapping):
            continue
        store_id = str(row.get("darkstore_id", "")).strip()
        region = str(row.get("city_region", "")).strip()
        sku_id = str(row.get("sku_id", "")).strip()
        category = str(row.get("sku_category", "general_fresh")).strip() or "general_fresh"
        zone = str(row.get("temp_zone", "chilled")).strip().lower()
        if not store_id or not region or not sku_id or zone not in VALID_TEMP_ZONES:
            continue
        key = (store_id, sku_id)
        if key in seen_keys:
            continue
        seen_keys.add(key)
        specs.append(
            ReplenTargetSpec(
                darkstore_id=store_id,
                city_region=region,
                sku_id=sku_id,
                sku_category=category,
                temp_zone=zone,
            )
        )
    return tuple(specs)


def slice_velocity_events(
    raw_events: Sequence[Mapping[str, Any]],
    window: WindowBounds,
    raw_heartbeats: Sequence[Mapping[str, Any]] = (),
    raw_targets: Sequence[Mapping[str, Any]] = (),
) -> IngestBatchSummary:
    """Slice raw events into [start, end) while guarding against empty batches and duplicates."""
    heartbeats = parse_heartbeat_records(raw_heartbeats, window.end_ts)
    targets = parse_target_specs(raw_targets)
    warnings: list[str] = []
    if not raw_events:
        warnings.append("empty_event_stream_received")
        return IngestBatchSummary(
            window=window,
            accepted_events=(),
            heartbeats=heartbeats,
            targets=targets,
            is_empty_batch=True,
            ingest_warnings=tuple(warnings),
        )

    accepted: list[SkuVelocityEvent] = []
    seen_ids: set[str] = set()
    dropped_window = 0
    dropped_dups = 0
    dropped_invalid = 0

    for row in raw_events:
        if not isinstance(row, Mapping):
            dropped_invalid += 1
            continue
        event_id = str(row.get("event_id", "")).strip()
        store_id = str(row.get("darkstore_id", "")).strip()
        region = str(row.get("city_region", "")).strip()
        sku_id = str(row.get("sku_id", "")).strip()
        category = str(row.get("sku_category", "general_fresh")).strip() or "general_fresh"
        zone = str(row.get("temp_zone", "")).strip().lower()
        schema_ver = str(row.get("schema_version", "v3")).strip().lower()
        ts_raw = row.get("event_ts")
        if not event_id or not store_id or not region or not sku_id or zone not in VALID_TEMP_ZONES or not ts_raw:
            dropped_invalid += 1
            continue
        if event_id in seen_ids:
            dropped_dups += 1
            continue
        try:
            event_ts = parse_utc_timestamp(ts_raw)
        except (TypeError, ValueError):
            dropped_invalid += 1
            continue
        if not window.contains(event_ts):
            dropped_window += 1
            continue
        metrics = sanitize_numeric_metrics(row.get("metrics"))
        if metrics is None:
            dropped_invalid += 1
            continue
        seen_ids.add(event_id)
        accepted.append(
            SkuVelocityEvent(
                event_id=event_id,
                darkstore_id=store_id,
                city_region=region,
                sku_id=sku_id,
                sku_category=category,
                temp_zone=zone,
                event_ts=event_ts,
                schema_version=schema_ver,
                metrics=metrics,
            )
        )

    accepted.sort(key=lambda ev: (ev.event_ts, ev.event_id))
    if not accepted:
        warnings.append("all_events_filtered_out")
    if dropped_window > 0:
        warnings.append(f"dropped_outside_half_open_window:{dropped_window}")

    return IngestBatchSummary(
        window=window,
        accepted_events=tuple(accepted),
        heartbeats=heartbeats,
        targets=targets,
        dropped_outside_window=dropped_window,
        dropped_duplicate_ids=dropped_dups,
        dropped_invalid_rows=dropped_invalid,
        is_empty_batch=(len(accepted) == 0),
        ingest_warnings=tuple(warnings),
    )

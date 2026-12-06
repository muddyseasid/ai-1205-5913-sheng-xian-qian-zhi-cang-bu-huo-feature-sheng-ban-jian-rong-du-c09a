"""Service facade for cross-version binning compatibility and contract hash binding."""

from __future__ import annotations

import threading
from contextlib import contextmanager
from typing import Any, Iterator, Mapping

from darkstore_replen_feats.binning_schema_bridge.contracts import (
    BridgedMetricRow,
    ContractBindingError,
    ContractBindingSnapshot,
)
from darkstore_replen_feats.binning_schema_bridge.schema_bridge import (
    assign_bins_for_snapshot,
    build_snapshot_from_config,
    translate_and_bin_metrics,
)


def build_snapshot_for_contract(
    schema_version: str,
    config_hash: str,
    velocity_edges: tuple[float, ...],
    spoilage_edges: tuple[float, ...],
    shelf_hours_edges: tuple[float, ...],
    aliases: Mapping[str, Mapping[str, str]] | None = None,
) -> ContractBindingSnapshot:
    """Build an immutable snapshot directly from explicit contract edges and hash.

    Used both to (re)bind the online contract and to reconstruct a historical contract
    during backfill, so the two paths produce byte-identical binning behaviour.
    """
    ver = schema_version.strip().lower()
    ver_bins = {
        "velocity_edges": [float(x) for x in velocity_edges],
        "spoilage_edges": [float(x) for x in spoilage_edges],
        "shelf_hours_edges": [float(x) for x in shelf_hours_edges],
    }
    cfg: dict[str, Any] = {"bin_definitions": {ver: ver_bins}}
    if aliases is not None:
        cfg["column_aliases"] = {k: dict(v) for k, v in aliases.items()}
    return build_snapshot_from_config(
        schema_version=ver,
        config_dict=cfg,
        explicit_hash=config_hash,
    )


class BinningSchemaBridgeService:
    """Maintains active binning contract snapshot and bridges v1/v2/v3 feature rows."""

    def __init__(
        self,
        initial_version: str = "v3",
        defaults_config: Mapping[str, Any] | None = None,
    ) -> None:
        self._defaults_config = dict(defaults_config or {})
        self._snapshot = build_snapshot_from_config(
            schema_version=initial_version,
            config_dict=self._defaults_config,
        )
        self._binding_history: list[tuple[str, str]] = [
            (self._snapshot.schema_version, self._snapshot.config_hash)
        ]
        # Re-entrant lock serialises binding swaps and the binding-history append so the
        # snapshot and its audit trail update atomically. Pin state is thread-local so
        # concurrent assembly requests each capture their own single contract snapshot.
        self._lock = threading.RLock()
        self._pin_state = threading.local()

    def _thread_pin_stack(self) -> list[ContractBindingSnapshot]:
        stack = getattr(self._pin_state, "stack", None)
        if stack is None:
            stack = []
            self._pin_state.stack = stack
        return stack

    @property
    def active_snapshot(self) -> ContractBindingSnapshot:
        """Return currently bound immutable contract snapshot."""
        with self._lock:
            return self._snapshot

    @property
    def defaults_config(self) -> dict[str, Any]:
        """Return the static defaults config this service was initialised with."""
        return self._defaults_config

    @property
    def active_config_hash(self) -> str:
        """Return active config_hash string."""
        return self.active_snapshot.config_hash

    @contextmanager
    def pinned_snapshot(self) -> Iterator[ContractBindingSnapshot]:
        """Pin the active snapshot for a whole batch assembly.

        Nested pins on the same thread reuse the outermost snapshot so a single
        ``(darkstore, sku)`` row assembled inside a larger batch sees the same contract.
        Each assembly request runs under the snapshot captured when it entered the pin,
        so a concurrent contract swap can never mix two contracts into one frame.
        """
        stack = self._thread_pin_stack()
        if not stack:
            stack.append(self.active_snapshot)
        else:
            stack.append(stack[-1])
        try:
            yield stack[-1]
        finally:
            stack.pop()

    def bind_contract_snapshot(
        self,
        snapshot: ContractBindingSnapshot,
    ) -> ContractBindingSnapshot:
        """Atomically install a fully built snapshot and record its binding history."""
        with self._lock:
            self._snapshot = snapshot
            self._binding_history.append((snapshot.schema_version, snapshot.config_hash))
        return snapshot

    def bind_contract_snapshot(
        self,
        snapshot: ContractBindingSnapshot,
    ) -> ContractBindingSnapshot:
        """Atomically install a fully built snapshot and record its binding history."""
        with self._lock:
            self._snapshot = snapshot
            self._binding_history.append((snapshot.schema_version, snapshot.config_hash))
        return snapshot

    def apply_contract_binding(
        self,
        schema_version: str,
        config_hash: str,
        velocity_edges: tuple[float, ...] | None = None,
        spoilage_edges: tuple[float, ...] | None = None,
        shelf_hours_edges: tuple[float, ...] | None = None,
    ) -> ContractBindingSnapshot:
        """Switch active binning edges and bind new config_hash atomically."""
        override_cfg = dict(self._defaults_config)
        if any(edge is not None for edge in (velocity_edges, spoilage_edges, shelf_hours_edges)):
            bin_defs = dict(override_cfg.get("bin_definitions", {}))
            base = build_snapshot_from_config(schema_version, override_cfg)
            bin_defs[schema_version.strip().lower()] = {
                "velocity_edges": list(velocity_edges or base.velocity_bins.edges),
                "spoilage_edges": list(spoilage_edges or base.spoilage_bins.edges),
                "shelf_hours_edges": list(shelf_hours_edges or base.shelf_hours_bins.edges),
            }
            override_cfg["bin_definitions"] = bin_defs
        new_snap = build_snapshot_from_config(
            schema_version=schema_version,
            config_dict=override_cfg,
            explicit_hash=config_hash,
        )
        return self.bind_contract_snapshot(new_snap)

    def bridge_metrics(
        self,
        raw_metrics: Mapping[str, float],
        source_version: str,
        expected_config_hash: str | None = None,
        snapshot: ContractBindingSnapshot | None = None,
    ) -> BridgedMetricRow:
        """Bridge raw metrics into canonical v3 schema and enforce active config_hash."""
        target = snapshot if snapshot is not None else self.active_snapshot
        if expected_config_hash is not None and expected_config_hash != target.config_hash:
            raise ContractBindingError(
                f"Stale config_hash {expected_config_hash!r}; active is {target.config_hash!r}"
            )
        return translate_and_bin_metrics(
            raw_metrics=raw_metrics,
            source_version=source_version,
            snapshot=target,
        )

    def bin_canonical_vector(
        self,
        canonical_metrics: Mapping[str, float],
        expected_config_hash: str | None = None,
        snapshot: ContractBindingSnapshot | None = None,
    ) -> dict[str, int]:
        """Compute monotonic bin indices directly on an already canonicalized dict."""
        target = snapshot if snapshot is not None else self.active_snapshot
        if expected_config_hash is not None and expected_config_hash != target.config_hash:
            raise ContractBindingError(
                f"Stale config_hash {expected_config_hash!r}; active is {target.config_hash!r}"
            )
        return assign_bins_for_snapshot(canonical_metrics, target)

    def binding_audit_trail(self) -> list[dict[str, str]]:
        """Return chronological history of bound (schema_version, config_hash) pairs."""
        return [
            {"schema_version": ver, "config_hash": chash}
            for ver, chash in self._binding_history
        ]

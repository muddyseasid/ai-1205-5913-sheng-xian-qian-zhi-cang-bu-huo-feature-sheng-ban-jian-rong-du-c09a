"""Contracts for replenishment feature contract versioning, overlap checks, and broadcasts."""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any


class ContractOverlapError(ValueError):
    """Raised when a new contract effective window [from, to) overlaps an existing one."""


def parse_contract_iso(ts_str: str) -> datetime:
    """Parse contract effective timestamp into UTC-aware datetime."""
    cleaned = ts_str.strip()
    if not cleaned:
        raise ValueError("Contract timestamp cannot be empty")
    if cleaned.endswith("Z"):
        cleaned = cleaned[:-1] + "+00:00"
    dt = datetime.fromisoformat(cleaned)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def compute_contract_hash(
    schema_version: str,
    velocity_edges: tuple[float, ...],
    spoilage_edges: tuple[float, ...],
    shelf_hours_edges: tuple[float, ...],
    effective_from: str,
    effective_to: str,
) -> str:
    """Compute deterministic 16-char SHA-256 config_hash for a contract specification."""
    payload = {
        "schema_version": schema_version.strip().lower(),
        "velocity_edges": [float(x) for x in velocity_edges],
        "spoilage_edges": [float(x) for x in spoilage_edges],
        "shelf_hours_edges": [float(x) for x in shelf_hours_edges],
        "effective_from": effective_from,
        "effective_to": effective_to,
    }
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:16]


@dataclass(frozen=True)
class ContractPublishRequest:
    """Input specification for upgrading or registering a replenishment contract."""

    contract_id: str
    schema_version: str
    effective_from: str
    effective_to: str
    velocity_edges: tuple[float, ...]
    spoilage_edges: tuple[float, ...]
    shelf_hours_edges: tuple[float, ...]
    expected_revision: int
    operator: str = "system"
    activate_now: bool = True

    @classmethod
    def from_dict(cls, payload: dict[str, Any], *, default_operator: str = "api") -> "ContractPublishRequest":
        """Build a request from a JSON/CLI dict, coercing numeric lists and bools."""
        return cls(
            contract_id=str(payload["contract_id"]),
            schema_version=str(payload.get("schema_version", "v3")),
            effective_from=str(payload["effective_from"]),
            effective_to=str(payload["effective_to"]),
            velocity_edges=tuple(float(x) for x in payload["velocity_edges"]),
            spoilage_edges=tuple(float(x) for x in payload["spoilage_edges"]),
            shelf_hours_edges=tuple(float(x) for x in payload["shelf_hours_edges"]),
            expected_revision=int(payload["expected_revision"]),
            operator=str(payload.get("operator", default_operator)),
            activate_now=_coerce_bool(payload.get("activate_now", True)),
        )


def _coerce_bool(value: Any) -> bool:
    """Coerce JSON/CLI truthy values (bool, 0/1, 'true'/'false') into a bool."""
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return bool(value)
    if isinstance(value, str):
        return value.strip().lower() in {"1", "true", "yes", "on"}
    return bool(value)


@dataclass(frozen=True)
class ReplenContractVersion:
    """Persisted replenishment contract version record in SQLite WAL."""

    contract_id: str
    schema_version: str
    revision: int
    effective_from: str
    effective_to: str
    config_hash: str
    velocity_edges: tuple[float, ...]
    spoilage_edges: tuple[float, ...]
    shelf_hours_edges: tuple[float, ...]
    status: str
    created_at: str

    def to_dict(self) -> dict[str, Any]:
        """Serialize contract version record to JSON-safe dict."""
        return {
            "contract_id": self.contract_id,
            "schema_version": self.schema_version,
            "revision": self.revision,
            "effective_from": self.effective_from,
            "effective_to": self.effective_to,
            "config_hash": self.config_hash,
            "velocity_edges": list(self.velocity_edges),
            "spoilage_edges": list(self.spoilage_edges),
            "shelf_hours_edges": list(self.shelf_hours_edges),
            "status": self.status,
            "created_at": self.created_at,
        }


@dataclass(frozen=True)
class ContractTransitionResult:
    """Result of an upgrade or rollback operation including downstream broadcast targets."""

    action: str
    active_contract: ReplenContractVersion
    previous_revision: int
    new_revision: int
    broadcast_targets: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        """Serialize transition result."""
        return {
            "action": self.action,
            "previous_revision": self.previous_revision,
            "new_revision": self.new_revision,
            "broadcast_targets": list(self.broadcast_targets),
            "active_contract": self.active_contract.to_dict(),
        }

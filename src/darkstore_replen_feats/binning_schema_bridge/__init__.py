"""M2: Cross-version v1/v2/v3 column alias and binning boundary bridge."""

from darkstore_replen_feats.binning_schema_bridge.contracts import (
    CANONICAL_COLUMNS,
    SUPPORTED_VERSIONS,
    URGENCY_FORMULA_VERSION,
    BridgedMetricRow,
    ContractBindingError,
    ContractBindingSnapshot,
    MonotonicBinSpec,
    compute_contract_fingerprint,
)
from darkstore_replen_feats.binning_schema_bridge.service import (
    BinningSchemaBridgeService,
    build_snapshot_for_contract,
)

__all__ = [
    "BinningSchemaBridgeService",
    "BridgedMetricRow",
    "CANONICAL_COLUMNS",
    "ContractBindingError",
    "ContractBindingSnapshot",
    "MonotonicBinSpec",
    "SUPPORTED_VERSIONS",
    "URGENCY_FORMULA_VERSION",
    "build_snapshot_for_contract",
    "compute_contract_fingerprint",
]

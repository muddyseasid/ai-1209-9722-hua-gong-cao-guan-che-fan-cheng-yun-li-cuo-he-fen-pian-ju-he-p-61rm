"""Compatibility re-export shim for the batch recovery capability.

The canonical implementation lives in :mod:`tanker_backhaul.recovery`; this module
keeps the descriptive ``tanker_backhaul.batch_recovery`` import path working.
"""

from tanker_backhaul.recovery.contracts import (
    BatchRecoveryDecision,
    DECISION_KEEP_FROZEN,
    DECISION_RESTORE,
    RecoveryAlert,
    RecoveryBenchReport,
    RecoveryError,
    RecoveryManifestError,
    RecoveryNotFoundError,
    RecoveryResult,
)
from tanker_backhaul.recovery.service import (
    BatchRecoveryOrchestrator,
    BatchRecoveryPlanner,
    BatchRecoveryService,
    RecoveryExecutor,
    RecoveryOrchestrator,
    RecoveryPlanner,
    RecoveryService,
)

__all__ = [
    "BatchRecoveryDecision",
    "BatchRecoveryOrchestrator",
    "BatchRecoveryPlanner",
    "BatchRecoveryService",
    "DECISION_KEEP_FROZEN",
    "DECISION_RESTORE",
    "RecoveryAlert",
    "RecoveryBenchReport",
    "RecoveryError",
    "RecoveryExecutor",
    "RecoveryManifestError",
    "RecoveryNotFoundError",
    "RecoveryOrchestrator",
    "RecoveryPlanner",
    "RecoveryResult",
    "RecoveryService",
]

"""Contracts for withdrawal-driven batch recovery, per-batch decisions, and alerts."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Tuple


class RecoveryError(RuntimeError):
    """Base error for withdrawal recovery planning and replay failures."""


class RecoveryNotFoundError(RecoveryError):
    """Raised when the withdrawal trigger batch or its ledger state is missing."""


class RecoveryManifestError(RecoveryError):
    """Raised when a recovery manifest cannot be resolved into logical batches."""


# Decision codes emitted by the system recovery planner.
DECISION_RESTORE = "RESTORE"
DECISION_KEEP_FROZEN = "KEEP_FROZEN"

REASON_WITHDRAWN_TOMBSTONE = "WITHDRAWN_BATCH_TOMBSTONE"
REASON_POLICY_VERSION_INVALID = "POLICY_VERSION_INVALID"
REASON_POLICY_NOT_ACTIVE = "POLICY_NOT_ACTIVE"
REASON_PAYLOAD_UNAVAILABLE = "PAYLOAD_UNAVAILABLE"
REASON_GATE_FAILED = "SAFETY_GATE_FAILED"
REASON_REPLAY_ERROR = "REPLAY_ERROR"
REASON_NO_ACTIVE_SAMPLES = "NO_ACTIVE_SAMPLES"
REASON_RESTORED_OK = "RECOVERY_RESTORED"


@dataclass(frozen=True, slots=True)
class RecoveryAlert:
    """A warning/alert row produced while withdrawing or recovering batches."""

    severity: str
    code: str
    message: str
    batch_id: str = ""
    run_id: str = ""
    event_type: str = ""
    detail: dict[str, Any] = field(default_factory=dict)
    alert_seq: int = 0
    created_at_ms: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "alert_seq": self.alert_seq,
            "severity": self.severity,
            "code": self.code,
            "event_type": self.event_type or self.code,
            "batch_id": self.batch_id,
            "run_id": self.run_id,
            "message": self.message,
            "detail": self.detail,
            "created_at_ms": self.created_at_ms,
        }


@dataclass(frozen=True, slots=True)
class BatchRecoveryDecision:
    """System decision for one cascade-frozen logical batch."""

    batch_id: str
    decision: str
    reason_code: str
    reason: str
    policy_version: int
    revision: int
    sequence: int
    slot_count: int
    active_count: int
    masked_count: int
    micro_batch_size: int
    checkpoint_id: str = ""
    recovered_revision: int = 0
    weights: Tuple[float, float, float, float] = (0.0, 0.0, 0.0, 0.0)
    bias: float = 0.0
    step_count: int = 0
    verdict_status: str = ""
    quarantined_corridors: Tuple[str, ...] = ()
    restored: bool = False
    detail: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "decision": self.decision,
            "restored": self.restored,
            "reason_code": self.reason_code,
            "reason": self.reason,
            "policy_version": self.policy_version,
            "revision": self.revision,
            "sequence": self.sequence,
            "slot_count": self.slot_count,
            "active_count": self.active_count,
            "masked_count": self.masked_count,
            "micro_batch_size": self.micro_batch_size,
            "checkpoint_id": self.checkpoint_id,
            "recovered_revision": self.recovered_revision,
            "weights": list(self.weights),
            "bias": self.bias,
            "step_count": self.step_count,
            "verdict_status": self.verdict_status,
            "quarantined_corridors": list(self.quarantined_corridors),
            "detail": self.detail,
        }


@dataclass(frozen=True, slots=True)
class RecoveryResult:
    """Outcome of one withdrawal-driven recovery decision run."""

    run_id: str
    trigger_batch_id: str
    status: str
    reason: str
    base_checkpoint_id: str
    base_weights: Tuple[float, float, float, float]
    base_bias: float
    restored_batches: Tuple[str, ...]
    kept_frozen_batches: Tuple[str, ...]
    decisions: Tuple[BatchRecoveryDecision, ...]
    alerts: Tuple[RecoveryAlert, ...]
    weights: Tuple[float, float, float, float]
    bias: float
    step_count: int
    cumulative_loss: str
    active_slots_total: int
    replayed_slots: int
    replayed_active_slots: int
    elapsed_ms: float
    created_at_ms: int
    persisted: bool = True

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "trigger_batch_id": self.trigger_batch_id,
            "status": self.status,
            "reason": self.reason,
            "persisted": self.persisted,
            "base_checkpoint_id": self.base_checkpoint_id,
            "base_weights": list(self.base_weights),
            "base_bias": self.base_bias,
            "restored_batches": list(self.restored_batches),
            "kept_frozen_batches": list(self.kept_frozen_batches),
            "decisions": [d.to_dict() for d in self.decisions],
            "alerts": [a.to_dict() for a in self.alerts],
            "weights": list(self.weights),
            "bias": self.bias,
            "step_count": self.step_count,
            "cumulative_loss": self.cumulative_loss,
            "active_slots_total": self.active_slots_total,
            "replayed_slots": self.replayed_slots,
            "replayed_active_slots": self.replayed_active_slots,
            "elapsed_ms": self.elapsed_ms,
            "created_at_ms": self.created_at_ms,
            "restored_count": len(self.restored_batches),
            "kept_frozen_count": len(self.kept_frozen_batches),
            "alert_count": len(self.alerts),
        }


@dataclass(frozen=True, slots=True)
class RecoveryBenchReport:
    """Throughput/latency/tracemalloc report for restoring N orders vs the baseline."""

    items: int
    batch_size: int
    logical_batches: int
    elapsed_ms: float
    throughput_items_per_sec: float
    peak_traced_kib: float
    restored_batches: int
    restored_orders: int
    baseline_elapsed_ms: float
    baseline_peak_traced_kib: float
    elapsed_ratio: float
    memory_ratio: float
    budget_multiplier: float
    within_budget: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "items_processed": self.items,
            "batch_size": self.batch_size,
            "logical_batches": self.logical_batches,
            "elapsed_ms": self.elapsed_ms,
            "throughput_items_per_sec": self.throughput_items_per_sec,
            "peak_traced_kib": self.peak_traced_kib,
            "restored_batches": self.restored_batches,
            "restored_orders": self.restored_orders,
            "baseline_elapsed_ms": self.baseline_elapsed_ms,
            "baseline_peak_traced_kib": self.baseline_peak_traced_kib,
            "elapsed_ratio": self.elapsed_ratio,
            "memory_ratio": self.memory_ratio,
            "budget_multiplier": self.budget_multiplier,
            "within_budget": self.within_budget,
        }

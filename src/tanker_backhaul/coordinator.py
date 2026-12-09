"""Top-level pipeline coordinator wiring all 7 tanker backhaul domain subpackages."""

from __future__ import annotations

import hashlib
import json
import random
from pathlib import Path
import threading
from typing import Any

from tanker_backhaul.compat_safety_gate.service import CompatSafetyGate
from tanker_backhaul.corridor_exact_red.contracts import CorridorReductionResult
from tanker_backhaul.corridor_exact_red.service import CorridorExactReducer
from tanker_backhaul.corridor_parity_bench.service import CorridorParityBenchService
from tanker_backhaul.hazmat_bid_intake.contracts import WindowWatermark
from tanker_backhaul.hazmat_bid_intake.service import HazmatBidIntakeService
from tanker_backhaul.match_grad_accum.service import MatchGradAccumulator
from tanker_backhaul.recovery.service import BatchRecoveryService
from tanker_backhaul.tanker_ledger_wal.contracts import (
    BatchWithdrawnError,
    CompatibilityPolicy,
)
from tanker_backhaul.tanker_ledger_wal.service import TankerLedgerStore
from tanker_backhaul.wash_mask_norm.service import WashMaskNormalizer


class TankerBackhaulCoordinator:
    """Coordinates intake, wash masking, exact reduction, accumulation, gate, and WAL ledger."""

    def __init__(self, db_path: str | Path = ":memory:", default_micro_batch_size: int = 8) -> None:
        self._lock = threading.RLock()
        self._default_micro_batch_size = max(1, int(default_micro_batch_size))
        self._ledger = TankerLedgerStore(db_path)
        self._intake = HazmatBidIntakeService()
        self._normalizer = WashMaskNormalizer()
        self._reducer = CorridorExactReducer()
        self._gate = CompatSafetyGate(self._ledger)
        self._bench = CorridorParityBenchService()

        active_policy = self._ledger.get_active_policy()
        ckpt = self._ledger.get_latest_active_checkpoint(max_policy_version=active_policy.policy_version)
        self._accum = MatchGradAccumulator(active_policy, ckpt.weights, ckpt.bias, ckpt.step_count)

        # In-memory payload registry lets withdrawal recovery replay cascade-frozen
        # batches that were submitted through this coordinator instance (the WAL stores
        # digests/summaries, not the full slot payloads).
        self._payload_registry: dict[str, dict[str, Any]] = {}
        self._recovery = BatchRecoveryService(
            self._ledger,
            intake=self._intake,
            normalizer=self._normalizer,
            reducer=self._reducer,
            gate=self._gate,
            payload_provider=self._payload_registry.get,
            default_micro_batch_size=self._default_micro_batch_size,
        )

    @property
    def recovery_service(self) -> BatchRecoveryService:
        return self._recovery

    @property
    def payload_registry(self) -> dict[str, dict[str, Any]]:
        return self._payload_registry

    def close(self) -> None:
        with self._lock:
            self._ledger.close()

    @property
    def ledger(self) -> TankerLedgerStore:
        return self._ledger

    def get_state(self) -> dict[str, Any]:
        with self._lock:
            policy = self._ledger.get_active_policy()
            ckpt = self._ledger.get_latest_active_checkpoint(max_policy_version=policy.policy_version)
            return {
                "policy": policy.to_dict(),
                "revision": self._ledger.get_current_revision(),
                "checkpoint": {
                    "checkpoint_id": ckpt.checkpoint_id,
                    "policy_version": ckpt.policy_version,
                    "revision": ckpt.revision,
                    "weights": list(ckpt.weights),
                    "bias": ckpt.bias,
                    "step_count": ckpt.step_count,
                    "cumulative_loss": ckpt.cumulative_loss,
                    "active_slots_total": ckpt.active_slots_total,
                    "status": ckpt.status,
                },
                "frozen_batches_count": self._ledger.count_frozen_batches(),
                "alerts": [
                    {
                        "alert_seq": a.alert_seq, "severity": a.severity, "code": a.code,
                        "event_type": a.event_type, "batch_id": a.batch_id, "run_id": a.run_id,
                        "message": a.message, "detail": a.detail, "created_at_ms": a.created_at_ms,
                    }
                    for a in self._ledger.list_alerts(limit=20)
                ],
                "alert_count": self._ledger.count_alerts(),
            }

    def get_alerts(self, limit: int = 100, severity: str | None = None) -> dict[str, Any]:
        with self._lock:
            alerts = self._ledger.list_alerts(limit=limit)
            if severity:
                wanted = str(severity).upper()
                alerts = [a for a in alerts if a.severity == wanted]
            return {
                "alerts": [
                    {
                        "alert_seq": a.alert_seq, "severity": a.severity, "code": a.code,
                        "event_type": a.event_type, "batch_id": a.batch_id, "run_id": a.run_id,
                        "message": a.message, "detail": a.detail, "created_at_ms": a.created_at_ms,
                    }
                    for a in alerts
                ],
                "count": len(alerts),
            }

    def get_audit(self, limit: int = 50) -> dict[str, Any]:
        with self._lock:
            commits = [
                {
                    "batch_id": c.batch_id, "policy_version": c.policy_version, "revision": c.revision,
                    "checkpoint_id": c.checkpoint_id, "status": c.status, "slot_count": c.slot_count,
                    "valid_count": c.valid_count, "masked_count": c.masked_count,
                    "corridor_summary": c.corridor_summary, "committed_at_ms": c.committed_at_ms,
                }
                for c in self._ledger.list_batch_commits()
            ]
            entries = [
                {
                    "seq": e.seq, "event_type": e.event_type, "policy_version": e.policy_version,
                    "batch_id": e.batch_id, "revision": e.revision, "detail": e.detail, "created_at_ms": e.created_at_ms,
                }
                for e in self._ledger.list_audit_entries(limit=limit)
            ]
            return {"batch_commits": commits, "audit_entries": entries}

    def publish_policy(self, payload: dict[str, Any]) -> dict[str, Any]:
        with self._lock:
            raw_pairs = payload.get("compat_pairs")
            compat_pairs = (
                {str(k): tuple(str(x) for x in v) for k, v in raw_pairs.items()}
                if isinstance(raw_pairs, dict)
                else None
            )
            policy = self._ledger.publish_policy(
                rule_name=str(payload.get("rule_name", "hazmat-compat-update")),
                compat_pairs=compat_pairs,
                min_scale_floor=float(payload.get("min_scale_floor", 1e-4)),
                max_spike_ratio=float(payload.get("max_spike_ratio", 12.0)),
                l2_clip_norm=float(payload.get("l2_clip_norm", 5.0)),
                lr_base=float(payload.get("lr_base", 0.08)),
                lr_decay=float(payload.get("lr_decay", 0.02)),
            )
            ckpt = self._ledger.get_latest_active_checkpoint(max_policy_version=policy.policy_version)
            self._accum.reset_for_policy(policy, ckpt.weights, ckpt.bias, ckpt.step_count)
            return policy.to_dict()

    def rollback_policy(self, target_version: int, reason: str = "manual_rollback") -> dict[str, Any]:
        with self._lock:
            receipt = self._ledger.rollback_policy(int(target_version), reason=reason)
            policy = self._ledger.get_active_policy()
            ckpt = receipt.restored_checkpoint
            self._accum.reset_for_policy(policy, ckpt.weights, ckpt.bias, ckpt.step_count)
            return {
                "target_version": receipt.target_version,
                "rolled_back_versions": list(receipt.rolled_back_versions),
                "frozen_batches": list(receipt.frozen_batches),
                "frozen_checkpoints": list(receipt.frozen_checkpoints),
                "restored_checkpoint": {
                    "checkpoint_id": ckpt.checkpoint_id, "policy_version": ckpt.policy_version,
                    "revision": ckpt.revision, "weights": list(ckpt.weights), "bias": ckpt.bias, "step_count": ckpt.step_count,
                },
            }

    def retract_batch(
        self,
        batch_id: str,
        reason: str = "late_retraction",
        *,
        auto_recover: bool = False,
        recovery_batches: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        """Withdraw a bad batch, cascade-freeze dependents, emit alerts, and (optionally)
        let the recovery system decide which compliant batches to restore immediately."""
        with self._lock:
            receipt = self._ledger.retract_late_batch(batch_id, reason=reason)
            ckpt = receipt.restored_checkpoint
            policy = self._ledger.get_active_policy()
            self._accum.reset_for_policy(policy, ckpt.weights, ckpt.bias, ckpt.step_count)

            self._ledger.record_alert(
                severity="WARNING",
                code="BATCH_WITHDRAWN",
                event_type="BATCH_RETRACTED",
                batch_id=batch_id,
                message=(
                    f"Batch '{batch_id}' withdrawn ({reason}); cascade froze "
                    f"{len(receipt.frozen_batches)} downstream batch(es): {list(receipt.frozen_batches)}"
                ),
                detail={
                    "reason": reason,
                    "frozen_batches": list(receipt.frozen_batches),
                    "frozen_checkpoints": list(receipt.frozen_checkpoints),
                    "restored_checkpoint": ckpt.checkpoint_id,
                    "weights": list(ckpt.weights),
                },
            )

            result: dict[str, Any] = {
                "retracted_batch": batch_id,
                "reason": reason,
                "frozen_batches": list(receipt.frozen_batches),
                "frozen_checkpoints": list(receipt.frozen_checkpoints),
                "restored_checkpoint": ckpt.checkpoint_id,
                "weights": list(ckpt.weights),
                "bias": ckpt.bias,
            }

            if auto_recover:
                recovery = self.recover_after_withdrawal(batch_id, batches=recovery_batches, reason=f"auto_after_{reason}")
                result["recovery"] = recovery
                result["weights"] = recovery["weights"]
                result["bias"] = recovery["bias"]
                result["restored_batches"] = recovery["restored_batches"]
                result["kept_frozen_batches"] = recovery["kept_frozen_batches"]

            result["alerts"] = self.get_alerts(limit=20)["alerts"]
            return result

    def recover_after_withdrawal(
        self,
        trigger_batch_id: str,
        batches: list[dict[str, Any]] | dict[str, Any] | None = None,
        reason: str = "withdrawal_recovery",
        *,
        commit: bool = True,
    ) -> dict[str, Any]:
        """System decision: restore eligible compliant frozen batches with rebuilt weights,
        keep policy-invalid/unsafe/payload-less batches frozen, and update alerts."""
        with self._lock:
            result = self._recovery.recover(trigger_batch_id, batches, reason=reason, commit=commit)
            policy = self._ledger.get_active_policy()
            self._accum.reset_for_policy(policy, result.weights, result.bias, result.step_count)
            return result.to_dict()

    # Descriptive aliases for alternative caller naming.
    def recover_batches(self, trigger_batch_id: str, batches: list[dict[str, Any]] | None = None,
                        reason: str = "withdrawal_recovery", *, commit: bool = True) -> dict[str, Any]:
        return self.recover_after_withdrawal(trigger_batch_id, batches, reason=reason, commit=commit)

    def restore_after_withdrawal(self, trigger_batch_id: str, batches: list[dict[str, Any]] | None = None,
                                 reason: str = "withdrawal_recovery", *, commit: bool = True) -> dict[str, Any]:
        return self.recover_after_withdrawal(trigger_batch_id, batches, reason=reason, commit=commit)

    # Additional naming aliases for the same system recovery entry point.
    recover = recover_after_withdrawal
    run_recovery = recover_after_withdrawal
    recover_frozen_batches = recover_after_withdrawal
    restore_frozen_batches = recover_after_withdrawal

    def plan_recovery(self, trigger_batch_id: str, batches: list[dict[str, Any]] | None = None,
                      reason: str = "recovery_plan") -> dict[str, Any]:
        with self._lock:
            return self._recovery.plan_recovery(trigger_batch_id, batches, reason=reason).to_dict()

    def recover_withdrawn_batches(self, trigger_batch_id: str, batches: list[dict[str, Any]] | None = None,
                                  reason: str = "withdrawal_recovery", *, commit: bool = True) -> dict[str, Any]:
        return self.recover_after_withdrawal(trigger_batch_id, batches, reason=reason, commit=commit)

    def get_recovery_runs(self, limit: int = 20) -> dict[str, Any]:
        with self._lock:
            return {"recovery_runs": self._ledger.list_recovery_runs(limit=limit)}

    def recovery_bench(self, items: int = 1000, batch_size: int = 50, budget_multiplier: float = 5.0) -> dict[str, Any]:
        with self._lock:
            return self._recovery.run_recovery_bench(
                items=items, batch_size=batch_size, budget_multiplier=budget_multiplier,
            ).to_dict()

    def process_batch(self, payload: dict[str, Any]) -> dict[str, Any]:
        with self._lock:
            batch_id = str(payload.get("batch_id", "")).strip()
            if not batch_id:
                raise ValueError("batch_id must be a non-empty string")
            raw_slots = payload.get("slots", [])
            if not isinstance(raw_slots, list):
                raise ValueError("slots must be a JSON array")

            active_policy: CompatibilityPolicy = self._ledger.get_active_policy()
            latest_ckpt = self._ledger.get_latest_active_checkpoint(max_policy_version=active_policy.policy_version)
            self._accum.reset_for_policy(active_policy, latest_ckpt.weights, latest_ckpt.bias, latest_ckpt.step_count)

            req_ver = int(payload.get("policy_version", active_policy.policy_version))
            expected_rev = int(payload.get("expected_revision", self._ledger.get_current_revision()))
            micro_batch_size = int(payload.get("micro_batch_size", self._default_micro_batch_size))

            epochs = [int(s["event_epoch_ms"]) for s in raw_slots if isinstance(s, dict) and "event_epoch_ms" in s]
            wm = WindowWatermark(
                int(payload.get("window_start_ms", min(epochs) if epochs else 0)),
                int(payload.get("window_end_ms", max(epochs) if epochs else 0)),
                int(payload.get("late_grace_ms", 300_000)),
            )
            digest_obj = {"batch_id": batch_id, "policy_version": req_ver, "window_start_ms": wm.window_start_ms, "window_end_ms": wm.window_end_ms, "slots": raw_slots}
            payload_digest = hashlib.sha256(json.dumps(digest_obj, sort_keys=True, default=str).encode("utf-8")).hexdigest()[:24]

            # Keep the exact submitted payload so a later withdrawal recovery can replay
            # this logical batch (the WAL only persists digests and corridor summaries).
            self._payload_registry[batch_id] = {
                "slots": raw_slots,
                "micro_batch_size": micro_batch_size,
                "window": {
                    "window_start_ms": wm.window_start_ms,
                    "window_end_ms": wm.window_end_ms,
                    "late_grace_ms": wm.late_grace_ms,
                },
                "policy_version": req_ver,
            }

            intake_rep = self._intake.ingest_batch(batch_id, raw_slots, wm, micro_batch_size, req_ver, False)
            merged_red = self._reduce_intake(batch_id, intake_rep, active_policy, req_ver)
            step_res = self._accum.finalize_step(apply_weights=False)
            try:
                decision = self._gate.commit_with_gate(batch_id, expected_rev, payload_digest, merged_red, step_res)
            except BatchWithdrawnError as exc:
                self._ledger.record_alert(
                    severity="WARNING",
                    code="WITHDRAWN_BATCH_RESUBMISSION_REJECTED",
                    event_type="BATCH_RESUBMIT_REJECTED",
                    batch_id=batch_id,
                    message=f"Re-submission of withdrawn batch '{batch_id}' was rejected: {exc}",
                    detail={"policy_version": req_ver, "payload_digest": payload_digest},
                )
                raise
            if decision.committed and not decision.deduplicated:
                self._accum.reset_for_policy(active_policy, decision.checkpoint.weights, decision.checkpoint.bias, decision.checkpoint.step_count)

            return {
                "batch_id": decision.batch_id, "status": decision.status, "committed": decision.committed,
                "deduplicated": decision.deduplicated, "policy_version": decision.policy_version, "revision": decision.revision,
                "weights": list(decision.checkpoint.weights), "bias": decision.checkpoint.bias, "step_count": decision.checkpoint.step_count,
                "active_slots": decision.active_slots, "masked_slots": decision.masked_slots, "rejected_slots": len(intake_rep.rejected),
                "verdict": {
                    "passed": decision.verdict.passed, "status": decision.verdict.status, "reason": decision.verdict.reason,
                    "quarantined_corridors": list(decision.verdict.quarantined_corridors),
                    "long_tail_preserved_corridors": list(decision.verdict.long_tail_preserved_corridors),
                },
            }

    def _reduce_intake(self, batch_id: str, intake_rep: Any, active_policy: CompatibilityPolicy, req_ver: int) -> CorridorReductionResult:
        if not intake_rep.slices:
            empty_norm = self._normalizer.normalize_batch(batch_id, (), active_policy)
            red = self._reducer.reduce_batch(empty_norm, self._accum.weights, self._accum.bias, active_policy)
            if req_ver != active_policy.policy_version:
                red = CorridorReductionResult(batch_id, req_ver, 0, 0, 0, red.loss_sum, red.grad_sum, red.bias_grad_sum, (), red.canonical_digest)
            self._accum.accumulate(red)
            return red

        global_moments = self._normalizer.merge_channel_moments(
            [self._normalizer.compute_channel_moments(sl.slots, active_policy) for sl in intake_rep.slices],
            active_policy.min_scale_floor,
        )
        slice_reds: list[CorridorReductionResult] = []
        for idx, sl in enumerate(intake_rep.slices):
            norm_res = self._normalizer.normalize_batch(f"{batch_id}-s{idx}", sl.slots, active_policy, moments=global_moments)
            red = self._reducer.reduce_batch(norm_res, self._accum.weights, self._accum.bias, active_policy)
            if req_ver != active_policy.policy_version:
                red = CorridorReductionResult(red.batch_id, req_ver, red.active_count, red.masked_count, red.masked_non_zero_contributions, red.loss_sum, red.grad_sum, red.bias_grad_sum, red.corridor_shards, red.canonical_digest)
            self._accum.accumulate(red)
            slice_reds.append(red)
        return self._reducer.merge_reductions(batch_id, slice_reds)

    def run_demo(self) -> dict[str, Any]:
        with self._lock:
            bids_v1 = self._bench.generate_sample_bids(count=24, seed=77, policy_version=1)
            res1 = self.process_batch({"batch_id": "demo-corridor-b1", "policy_version": 1, "expected_revision": self._ledger.get_current_revision(), "micro_batch_size": 6, "slots": [s.to_dict() for s in bids_v1]})
            replay_res = self.process_batch({"batch_id": "demo-corridor-b1", "policy_version": 1, "expected_revision": self._ledger.get_current_revision(), "micro_batch_size": 6, "slots": [s.to_dict() for s in bids_v1]})
            parity = self._bench.verify_five_way_parity(bids_v1, self._ledger.get_active_policy())
            self.publish_policy({"rule_name": "demo-compat-v2"})
            bids_v2 = self._bench.generate_sample_bids(count=12, seed=88, policy_version=2)
            res2 = self.process_batch({"batch_id": "demo-corridor-b2", "policy_version": 2, "expected_revision": self._ledger.get_current_revision(), "micro_batch_size": 4, "slots": [s.to_dict() for s in bids_v2]})
            rollback_res = self.rollback_policy(1, reason="demo_verify_freeze")
            return {
                "batch_1": res1, "idempotent_replay": replay_res,
                "five_way_parity": {"all_equal": parity.all_equal, "max_weight_diff": parity.max_weight_diff},
                "batch_2_v2": res2, "rollback_to_v1": rollback_res, "final_state": self.get_state(),
            }

    def run_recovery_demo(self) -> dict[str, Any]:
        """End-to-end withdrawal recovery narrative with parity and safety guards."""
        with self._lock:
            bench = self._bench

            def slots_dict(count: int, seed: int, policy_version: int = 1) -> list[dict[str, Any]]:
                return [s.to_dict() for s in bench.generate_sample_bids(count=count, seed=seed, policy_version=policy_version)]

            def clean_chain(base_slots: list[dict[str, Any]], good_a: list[dict[str, Any]], good_b: list[dict[str, Any]]) -> dict[str, Any]:
                clean = TankerBackhaulCoordinator(":memory:", default_micro_batch_size=6)
                try:
                    clean.process_batch({"batch_id": "rc-base", "policy_version": 1, "expected_revision": 0, "micro_batch_size": 6, "slots": base_slots})
                    clean.process_batch({"batch_id": "rc-good-a", "policy_version": 1, "expected_revision": 1, "micro_batch_size": 7, "slots": good_a})
                    clean.process_batch({"batch_id": "rc-good-b", "policy_version": 1, "expected_revision": 2, "micro_batch_size": 4, "slots": good_b})
                    state = clean.get_state()
                    return {"weights": state["checkpoint"]["weights"], "bias": state["checkpoint"]["bias"],
                            "step_count": state["checkpoint"]["step_count"]}
                finally:
                    clean.close()

            base_slots = slots_dict(18, 3101)
            bad_slots = slots_dict(12, 3102)
            good_a_slots = slots_dict(20, 3103)
            good_b_slots = slots_dict(20, 3104)
            clean_ref = clean_chain(base_slots, good_a_slots, good_b_slots)

            # --- Scenario A: cascade withdrawal, system recovery from registry payloads ---
            coord_a = TankerBackhaulCoordinator(":memory:", default_micro_batch_size=6)
            try:
                coord_a.process_batch({"batch_id": "rc-base", "policy_version": 1, "expected_revision": 0, "micro_batch_size": 6, "slots": base_slots})
                coord_a.process_batch({"batch_id": "rc-wash-misjudged", "policy_version": 1, "expected_revision": 1, "micro_batch_size": 5, "slots": bad_slots})
                coord_a.process_batch({"batch_id": "rc-good-a", "policy_version": 1, "expected_revision": 2, "micro_batch_size": 7, "slots": good_a_slots})
                coord_a.process_batch({"batch_id": "rc-good-b", "policy_version": 1, "expected_revision": 3, "micro_batch_size": 4, "slots": good_b_slots})
                coord_a.retract_batch("rc-wash-misjudged", reason="wash_cert_misjudgment_audit")
                recovery_a = coord_a.recover_after_withdrawal("rc-wash-misjudged", reason="demo_system_recovery")
                diff_a = max(abs(float(x) - float(y)) for x, y in zip(recovery_a["weights"], clean_ref["weights"]))
                bias_diff_a = abs(recovery_a["bias"] - clean_ref["bias"])

                # Withdrawn batch re-submission must be rejected and raise an alert.
                resubmit_rejected = False
                resubmit_error = ""
                try:
                    coord_a.process_batch({"batch_id": "rc-wash-misjudged", "policy_version": 1, "expected_revision": 1, "micro_batch_size": 5, "slots": bad_slots})
                except BatchWithdrawnError as exc:
                    resubmit_rejected = True
                    resubmit_error = str(exc)
                alerts_after = coord_a.get_alerts(limit=50)["alerts"]
            finally:
                coord_a.close()

            # --- Scenario B: compliant orders restored as shuffled out-of-order split pieces ---
            coord_b = TankerBackhaulCoordinator(":memory:", default_micro_batch_size=6)
            try:
                coord_b.process_batch({"batch_id": "rc-base", "policy_version": 1, "expected_revision": 0, "micro_batch_size": 6, "slots": base_slots})
                coord_b.process_batch({"batch_id": "rc-wash-misjudged", "policy_version": 1, "expected_revision": 1, "micro_batch_size": 5, "slots": bad_slots})
                coord_b.process_batch({"batch_id": "rc-good-a", "policy_version": 1, "expected_revision": 2, "micro_batch_size": 7, "slots": good_a_slots})
                coord_b.process_batch({"batch_id": "rc-good-b", "policy_version": 1, "expected_revision": 3, "micro_batch_size": 4, "slots": good_b_slots})
                coord_b.retract_batch("rc-wash-misjudged", reason="wash_cert_misjudgment_audit")

                rng = random.Random(4242)
                piece_manifest: list[dict[str, Any]] = []
                for gid, slots, pieces_n in (("rc-good-a", good_a_slots, 4), ("rc-good-b", good_b_slots, 5)):
                    chunk = (len(slots) + pieces_n - 1) // pieces_n
                    for idx, start in enumerate(range(0, len(slots), chunk)):
                        piece_manifest.append({
                            "batch_id": f"{gid}-piece-{idx}",
                            "group_id": gid,
                            "sequence": idx,
                            "slots": slots[start : start + chunk],
                        })
                rng.shuffle(piece_manifest)
                recovery_b = coord_b.recover_after_withdrawal(
                    "rc-wash-misjudged", batches=piece_manifest, reason="demo_shuffled_split_recovery",
                )
                diff_b = max(abs(float(x) - float(y)) for x, y in zip(recovery_b["weights"], clean_ref["weights"]))
                bias_diff_b = abs(recovery_b["bias"] - clean_ref["bias"])
                piece_count = len(piece_manifest)
            finally:
                coord_b.close()

            # --- Scenario C: rule rollback must block restoration of invalidated v2 batches ---
            coord_c = TankerBackhaulCoordinator(":memory:", default_micro_batch_size=6)
            try:
                rb_base = slots_dict(10, 3105)
                rb_bad = slots_dict(8, 3106)
                rb_v2 = slots_dict(10, 3107, policy_version=2)
                coord_c.process_batch({"batch_id": "rb-base", "policy_version": 1, "expected_revision": 0, "micro_batch_size": 5, "slots": rb_base})
                base_state_weights = coord_c.get_state()["checkpoint"]["weights"]
                coord_c.process_batch({"batch_id": "rb-wash-bad", "policy_version": 1, "expected_revision": 1, "micro_batch_size": 4, "slots": rb_bad})
                coord_c.publish_policy({"rule_name": "recovery-guard-compat-v2"})
                coord_c.process_batch({"batch_id": "rb-v2-rule", "policy_version": 2, "expected_revision": 2, "micro_batch_size": 5, "slots": rb_v2})
                coord_c.rollback_policy(1, reason="rule_rollback_guard_demo")
                coord_c.retract_batch("rb-wash-bad", reason="wash_misjudgment_audit")
                recovery_c = coord_c.recover_after_withdrawal("rb-wash-bad", reason="demo_rollback_guard")
                guard_weights_match = all(abs(a - b) <= 1e-12 for a, b in zip(recovery_c["weights"], base_state_weights))
                v2_decision = next((d for d in recovery_c["decisions"] if d["batch_id"] == "rb-v2-rule"), None)
                v2_still_frozen = coord_c.ledger.get_batch_record("rb-v2-rule").status == "FROZEN"
                guard_alerts = coord_c.get_alerts(limit=50)["alerts"]
                guard_block_codes = [a["code"] for a in guard_alerts if a["code"] == "POLICY_VERSION_INVALID"]
            finally:
                coord_c.close()

            return {
                "scenario_a_cascade_recovery": {
                    "restored_batches": recovery_a["restored_batches"],
                    "kept_frozen_batches": recovery_a["kept_frozen_batches"],
                    "recovered_weights": recovery_a["weights"],
                    "clean_counterfactual_weights": clean_ref["weights"],
                    "max_weight_diff": diff_a,
                    "max_bias_diff": bias_diff_a,
                    "parity_with_clean_chain": diff_a <= 1e-12 and bias_diff_a <= 1e-12,
                    "alerts": recovery_a["alerts"],
                },
                "scenario_b_shuffled_split_parity": {
                    "split_pieces": piece_count,
                    "restored_batches": recovery_b["restored_batches"],
                    "recovered_weights": recovery_b["weights"],
                    "clean_counterfactual_weights": clean_ref["weights"],
                    "max_weight_diff": diff_b,
                    "max_bias_diff": bias_diff_b,
                    "parity_with_whole_batch": diff_b <= 1e-12 and bias_diff_b <= 1e-12,
                },
                "scenario_c_rollback_guard": {
                    "active_policy_version": 1,
                    "restored_batches": recovery_c["restored_batches"],
                    "kept_frozen_batches": recovery_c["kept_frozen_batches"],
                    "v2_decision_reason": v2_decision["reason_code"] if v2_decision else None,
                    "v2_batch_still_frozen": v2_still_frozen,
                    "weights_unchanged_at_base": guard_weights_match,
                    "policy_block_alerts": guard_block_codes,
                },
                "scenario_d_withdrawn_resubmission": {
                    "rejected": resubmit_rejected,
                    "error": resubmit_error,
                    "rejection_alert_codes": [a["code"] for a in alerts_after if a["code"] == "WITHDRAWN_BATCH_RESUBMISSION_REJECTED"],
                },
            }

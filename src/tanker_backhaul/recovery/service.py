"""Withdrawal-driven batch recovery planner and exact replay executor.

After a tank-wash misjudgment batch is withdrawn, the ledger cascade freezes every
later batch and reverts the active checkpoint to the last uncontaminated one. This
service decides per frozen batch whether it is safe to restore, then replays the
eligible compliant batches through the same hard-mask -> Decimal canonical reduction
-> gradient accumulation -> safety gate pipeline used by the online coordinator.

The replay is topology invariant: split pieces arriving out of order are reassembled
by logical batch id, their channel moments are merged and all piece reductions feed a
single optimizer step, so the recovered weights equal restoring the whole logical
batch in one call. Batches bound to a policy version that is no longer active (e.g.
after a rule rollback), withdrawn tombstones, payload-less batches, and gate failures
are kept frozen with an explicit reason and raise operational alerts.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
import itertools
import time
import tracemalloc
from typing import Any, Callable, Sequence

from tanker_backhaul.compat_safety_gate.service import CompatSafetyGate
from tanker_backhaul.corridor_exact_red.service import CorridorExactReducer
from tanker_backhaul.hazmat_bid_intake.contracts import TankerBidSlot, WindowWatermark
from tanker_backhaul.hazmat_bid_intake.service import HazmatBidIntakeService
from tanker_backhaul.match_grad_accum.service import MatchGradAccumulator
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
    REASON_GATE_FAILED,
    REASON_PAYLOAD_UNAVAILABLE,
    REASON_POLICY_NOT_ACTIVE,
    REASON_POLICY_VERSION_INVALID,
    REASON_REPLAY_ERROR,
    REASON_RESTORED_OK,
    REASON_WITHDRAWN_TOMBSTONE,
)
from tanker_backhaul.tanker_ledger_wal.contracts import (
    BatchCommitRecord,
    CompatibilityPolicy,
)
from tanker_backhaul.tanker_ledger_wal.service import TankerLedgerStore
from tanker_backhaul.wash_mask_norm.service import WashMaskNormalizer

_RUN_COUNTER = itertools.count(1)


@dataclass
class _GroupSpec:
    """Resolved logical recovery batch: one optimizer step over merged pieces."""

    logical_id: str
    slots: list[Any]
    micro_batch_size: int
    order_hint: int = 0
    window: dict[str, int] | None = None
    source: str = "manifest"


@dataclass
class _ReplayOutcome:
    step: Any
    reduction: Any
    verdict: Any


def _epoch_of(slot: Any) -> int | None:
    if isinstance(slot, TankerBidSlot):
        return int(slot.event_epoch_ms)
    if isinstance(slot, dict) and "event_epoch_ms" in slot:
        try:
            return int(slot["event_epoch_ms"])
        except (TypeError, ValueError):
            return None
    return None


def _as_weight_tuple(values: Sequence[float]) -> tuple[float, float, float, float]:
    raw = [float(v) for v in values]
    if len(raw) >= 4:
        return (raw[0], raw[1], raw[2], raw[3])
    return (raw[0] if len(raw) > 0 else 0.0, raw[1] if len(raw) > 1 else 0.0,
            raw[2] if len(raw) > 2 else 0.0, 0.0)


class BatchRecoveryService:
    """Plans and executes system-decided restoration of cascade-frozen batches."""

    def __init__(
        self,
        ledger: TankerLedgerStore,
        *,
        intake: HazmatBidIntakeService | None = None,
        normalizer: WashMaskNormalizer | None = None,
        reducer: CorridorExactReducer | None = None,
        gate: CompatSafetyGate | None = None,
        payload_provider: Callable[[str], dict[str, Any] | None] | None = None,
        default_micro_batch_size: int = 8,
    ) -> None:
        self._ledger = ledger
        self._intake = intake or HazmatBidIntakeService()
        self._normalizer = normalizer or WashMaskNormalizer()
        self._reducer = reducer or CorridorExactReducer()
        self._gate = gate or CompatSafetyGate(ledger)
        self._payload_provider = payload_provider
        self._default_micro_batch_size = max(1, int(default_micro_batch_size))

    # ------------------------------------------------------------------ public API

    def plan_recovery(
        self,
        trigger_batch_id: str,
        batches: Sequence[dict[str, Any]] | dict[str, Any] | None = None,
        reason: str = "withdrawal_recovery_plan",
    ) -> RecoveryResult:
        """Dry-run the recovery decision without mutating the ledger."""
        return self._run(trigger_batch_id, batches, reason=reason, commit=False)

    def recover(
        self,
        trigger_batch_id: str,
        batches: Sequence[dict[str, Any]] | dict[str, Any] | None = None,
        reason: str = "withdrawal_recovery",
        *,
        commit: bool = True,
    ) -> RecoveryResult:
        """Decide and (optionally) execute restoration for the withdrawal cascade."""
        return self._run(trigger_batch_id, batches, reason=reason, commit=commit)

    # Convenience aliases used by callers that prefer restore-naming.
    recover_after_withdrawal = recover
    recover_batches = recover
    restore = recover
    restore_frozen_batches = recover
    execute_recovery = recover
    run_recovery = recover
    plan = plan_recovery
    decide = plan_recovery
    plan_recovery_decision = plan_recovery

    def run_recovery_bench(
        self,
        items: int = 1000,
        batch_size: int = 50,
        budget_multiplier: float = 5.0,
        seed: int = 2611,
    ) -> RecoveryBenchReport:
        """Benchmark restoring ``items`` compliant orders and compare with the baseline."""
        if items <= 0 or batch_size <= 0:
            raise ValueError("items and batch_size must be positive")
        # Local import avoids a module-import cycle (parity bench imports ledger only,
        # but keeping the dependency lazy mirrors the CLI composition root).
        from tanker_backhaul.corridor_parity_bench.service import CorridorParityBenchService

        parity_bench = CorridorParityBenchService()
        baseline = parity_bench.run_linear_bench(items=items, batch_size=batch_size)

        ledger = TankerLedgerStore(":memory:")
        started_trace = not tracemalloc.is_tracing()
        try:
            policy = ledger.get_active_policy()
            bids = parity_bench.generate_sample_bids(count=items, seed=seed, policy_version=policy.policy_version)
            groups = [list(bids[i : i + batch_size]) for i in range(0, items, batch_size)]

            # Build the exact withdrawal cascade shape: one misjudged wash batch at
            # revision 1, then ``len(groups)`` compliant batches that get frozen.
            ledger.commit_batch_checkpoint(
                batch_id="rec-trigger-wash", policy_version=1, expected_revision=0,
                payload_digest="dig-rec-trigger", weights=(0.0, 0.0, 0.0, 0.0), bias=0.0,
                step_count=1, cumulative_loss="0", active_slots_total=0,
                slot_count=8, valid_count=8, masked_count=0,
                corridor_summary={"kind": "wash_misjudgment"},
            )
            for idx, chunk in enumerate(groups):
                ledger.commit_batch_checkpoint(
                    batch_id=f"rec-good-{idx:04d}", policy_version=1, expected_revision=1 + idx,
                    payload_digest=f"dig-rec-orig-{idx:04d}", weights=(0.0, 0.0, 0.0, 0.0), bias=0.0,
                    step_count=1 + idx, cumulative_loss="0", active_slots_total=0,
                    slot_count=len(chunk), valid_count=len(chunk), masked_count=0,
                    corridor_summary={"placeholder_chain": True},
                )
            ledger.retract_late_batch("rec-trigger-wash", reason="wash_misjudgment_audit")

            service = BatchRecoveryService(ledger, default_micro_batch_size=batch_size)
            manifest = [
                {
                    "batch_id": f"rec-good-{idx:04d}",
                    "slots": chunk,
                    "micro_batch_size": batch_size,
                }
                for idx, chunk in enumerate(groups)
            ]

            if started_trace:
                tracemalloc.start()
            tracemalloc.reset_peak()
            t0 = time.perf_counter()
            result = service.recover("rec-trigger-wash", manifest, reason="recovery_bench_1000")
            t1 = time.perf_counter()
            _, peak_bytes = tracemalloc.get_traced_memory()
        finally:
            if started_trace:
                tracemalloc.stop()
            ledger.close()

        elapsed_ms = max(1e-6, (t1 - t0) * 1000.0)
        peak_kib = peak_bytes / 1024.0
        elapsed_ratio = elapsed_ms / max(1e-6, baseline.elapsed_ms)
        memory_ratio = peak_kib / max(1e-6, baseline.peak_traced_kib)
        restored_orders = sum(d.active_count for d in result.decisions if d.decision == DECISION_RESTORE)
        return RecoveryBenchReport(
            items=items,
            batch_size=batch_size,
            logical_batches=len(groups),
            elapsed_ms=elapsed_ms,
            throughput_items_per_sec=(items / elapsed_ms) * 1000.0,
            peak_traced_kib=peak_kib,
            restored_batches=len(result.restored_batches),
            restored_orders=restored_orders,
            baseline_elapsed_ms=baseline.elapsed_ms,
            baseline_peak_traced_kib=baseline.peak_traced_kib,
            elapsed_ratio=elapsed_ratio,
            memory_ratio=memory_ratio,
            budget_multiplier=float(budget_multiplier),
            within_budget=(elapsed_ratio <= budget_multiplier and memory_ratio <= budget_multiplier),
        )

    # ------------------------------------------------------------------ core run

    def _run(
        self,
        trigger_batch_id: str,
        batches: Sequence[dict[str, Any]] | dict[str, Any] | None,
        *,
        reason: str,
        commit: bool,
    ) -> RecoveryResult:
        started = time.perf_counter()
        now_ms = int(time.time() * 1000)
        run_id = f"{'rec' if commit else 'plan'}-{trigger_batch_id}-{now_ms}-{next(_RUN_COUNTER):04d}"

        trigger = self._ledger.get_batch_record(trigger_batch_id)
        if trigger is None:
            raise RecoveryNotFoundError(f"Withdrawal trigger batch '{trigger_batch_id}' does not exist")
        if commit and trigger.status != "RETRACTED":
            raise RecoveryError(
                f"Trigger batch '{trigger_batch_id}' has status '{trigger.status}'; recovery requires a RETRACTED withdrawal"
            )

        policy = self._ledger.get_active_policy()
        base_ckpt = self._ledger.get_latest_active_checkpoint(max_policy_version=policy.policy_version)

        manifest_groups = self._normalize_manifest(batches)
        candidates = self._build_candidates(trigger, manifest_groups)

        cur_w = tuple(float(w) for w in base_ckpt.weights)
        cur_b = float(base_ckpt.bias)
        cur_step = int(base_ckpt.step_count)
        cur_loss = Decimal(str(base_ckpt.cumulative_loss or "0"))
        cur_active_total = int(base_ckpt.active_slots_total)

        decision_rows: list[dict[str, Any]] = []
        restoration_rows: list[dict[str, Any]] = []
        alerts: list[RecoveryAlert] = []
        replayed_slots = 0
        replayed_active = 0

        alerts.append(
            RecoveryAlert(
                severity="INFO",
                code="WITHDRAWAL_RECOVERY_RUN",
                event_type="RECOVERY_STARTED",
                batch_id=trigger_batch_id,
                run_id=run_id,
                message=f"Withdrawal '{trigger_batch_id}' drives recovery decision over {len(candidates)} frozen batch candidate(s)",
                detail={"reason": reason, "base_checkpoint": base_ckpt.checkpoint_id, "commit": commit},
                created_at_ms=now_ms,
            )
        )

        for seq, candidate in enumerate(candidates):
            gid = candidate["batch_id"]
            record: BatchCommitRecord | None = candidate["record"]
            group: _GroupSpec | None = candidate["group"]
            row_revision = int(record.revision) if record else 0
            row_policy = int(record.policy_version) if record else int(policy.policy_version)
            slot_count = len(group.slots) if group is not None else int(record.slot_count if record else 0)

            hold = self._classify_hard_block(gid, record, policy)
            payload_window = group.window if group is not None else None
            raw_slots = list(group.slots) if group is not None else []
            mbs = group.micro_batch_size if group is not None else self._default_micro_batch_size

            if hold is None and group is None and self._payload_provider is not None:
                provided = self._payload_provider(gid)
                if isinstance(provided, dict):
                    raw_slots = list(provided.get("slots", ()) or ())
                    mbs = int(provided.get("micro_batch_size", self._default_micro_batch_size) or self._default_micro_batch_size)
                    win = provided.get("window")
                    if isinstance(win, dict):
                        payload_window = {k: int(win[k]) for k in ("window_start_ms", "window_end_ms", "late_grace_ms") if k in win}
                    if raw_slots:
                        group = _GroupSpec(gid, raw_slots, mbs, order_hint=seq, window=payload_window, source="registry")

            if hold is None and not raw_slots:
                hold = (REASON_PAYLOAD_UNAVAILABLE,
                        f"Frozen batch '{gid}' has no replay payload in the recovery manifest or local payload registry; kept frozen pending review")

            outcome: _ReplayOutcome | None = None
            replay_error = ""
            if hold is None:
                try:
                    outcome = self._replay_group(
                        logical_id=gid, raw_slots=raw_slots, micro_batch_size=mbs,
                        policy=policy, weights=cur_w, bias=cur_b, step_count=cur_step,
                        window=payload_window,
                    )
                except Exception as exc:  # noqa: BLE001 - recovery must isolate one bad batch
                    replay_error = f"{type(exc).__name__}: {exc}"
                    hold = (REASON_REPLAY_ERROR, f"Replay of batch '{gid}' failed: {replay_error}")

            if hold is None and outcome is not None and not outcome.verdict.passed:
                status = outcome.verdict.status
                hold = (REASON_GATE_FAILED,
                        f"Batch '{gid}' re-evaluated under active policy v{policy.policy_version} failed safety gate {status}: {outcome.verdict.reason}")

            if hold is not None:
                code, message = hold
                decision_rows.append(self._decision_row(
                    batch_id=gid, decision=DECISION_KEEP_FROZEN, reason_code=code, reason=message,
                    policy_version=row_policy, revision=row_revision, sequence=seq,
                    slot_count=slot_count, active_count=0, masked_count=int(record.masked_count if record else 0),
                    micro_batch_size=mbs, weights=cur_w, bias=cur_b, step_count=cur_step,
                    verdict_status=(outcome.verdict.status if outcome is not None else ""),
                    corridors=(tuple(outcome.verdict.quarantined_corridors) if outcome is not None else ()),
                    detail={"replay_error": replay_error} if replay_error else {},
                ))
                alerts.append(RecoveryAlert(
                    severity="WARNING", code=code, event_type="RECOVERY_HOLD_FROZEN",
                    batch_id=gid, run_id=run_id, message=message,
                    detail={"policy_version": row_policy, "revision": row_revision,
                            "quarantined_corridors": list(outcome.verdict.quarantined_corridors) if outcome is not None else []},
                    created_at_ms=now_ms,
                ))
                continue

            assert outcome is not None
            step = outcome.step
            red = outcome.reduction
            verdict = outcome.verdict
            new_step = int(step.step_index) + (1 if step.applied else 0)
            new_loss = cur_loss + red.loss_sum
            new_active_total = cur_active_total + int(red.active_count)

            restored_weights = tuple(float(w) for w in step.new_weights)
            restored_bias = float(step.new_bias)
            restoration = {
                "batch_id": gid,
                "policy_version": int(policy.policy_version),
                "original_revision": row_revision,
                "reason_code": REASON_RESTORED_OK,
                "weights": restored_weights,
                "bias": restored_bias,
                "step_count": new_step,
                "cumulative_loss": str(new_loss),
                "active_slots_total": new_active_total,
                "slot_count": int(red.active_count + red.masked_count),
                "valid_count": int(red.active_count),
                "masked_count": int(red.masked_count),
                "corridor_summary": {
                    "verdict": verdict.status,
                    "quarantined_corridors": list(verdict.quarantined_corridors),
                    "long_tail_preserved": list(verdict.long_tail_preserved_corridors),
                    "canonical_digest": red.canonical_digest,
                    "recovery_run_id": run_id,
                },
                "payload_digest": str(record.payload_digest) if record is not None else f"recovery:{run_id}:{gid}",
                "sequence": seq,
            }
            restoration_rows.append(restoration)
            decision_rows.append(self._decision_row(
                batch_id=gid, decision=DECISION_RESTORE, reason_code=REASON_RESTORED_OK,
                reason=f"Compliant batch '{gid}' replayed exactly under active policy v{policy.policy_version} and passed the safety gate; weights rebuilt without the withdrawn batch",
                policy_version=row_policy, revision=row_revision, sequence=seq,
                slot_count=int(red.active_count + red.masked_count), active_count=int(red.active_count),
                masked_count=int(red.masked_count), micro_batch_size=mbs,
                weights=restored_weights, bias=restored_bias, step_count=new_step,
                verdict_status=verdict.status,
                corridors=tuple(cs.corridor_id for cs in red.corridor_shards),
                detail={"canonical_digest": red.canonical_digest, "clipped": bool(step.clipped),
                        "mean_loss": float(step.mean_loss)},
            ))
            replayed_slots += int(red.active_count + red.masked_count)
            replayed_active += int(red.active_count)
            cur_w, cur_b, cur_step, cur_loss, cur_active_total = (
                restored_weights, restored_bias, new_step, new_loss, new_active_total,
            )

        restored_ids = tuple(r["batch_id"] for r in restoration_rows)
        held_ids = tuple(d["batch_id"] for d in decision_rows if d["decision"] == DECISION_KEEP_FROZEN)
        elapsed_ms = max(1e-6, (time.perf_counter() - started) * 1000.0)

        alerts.append(RecoveryAlert(
            severity="INFO" if not held_ids else "WARNING",
            code="RECOVERY_COMPLETED",
            event_type="RECOVERY_RUN_COMPLETED",
            batch_id=trigger_batch_id,
            run_id=run_id,
            message=(
                f"Recovery decided {len(restored_ids)} batch(es) to restore and {len(held_ids)} to keep frozen; "
                f"rebuilt weights from checkpoint {base_ckpt.checkpoint_id}"
            ),
            detail={"restored_batches": list(restored_ids), "kept_frozen_batches": list(held_ids),
                    "final_weights": list(cur_w), "elapsed_ms": round(elapsed_ms, 3)},
            created_at_ms=now_ms,
        ))

        restored_meta: dict[str, dict[str, Any]] = {}
        if commit:
            committed = self._ledger.commit_recovery_run(
                run_id=run_id,
                trigger_batch_id=trigger_batch_id,
                reason=reason,
                status="COMPLETED",
                base_checkpoint_id=base_ckpt.checkpoint_id,
                elapsed_ms=elapsed_ms,
                detail={"policy_version": policy.policy_version, "base_revision": base_ckpt.revision,
                        "replayed_slots": replayed_slots, "replayed_active_slots": replayed_active},
                decisions=decision_rows,
                restorations=restoration_rows,
                alerts=[self._alert_row(a) for a in alerts],
                created_at_ms=now_ms,
            )
            restored_meta = {m["batch_id"]: m for m in committed["restored"]}

        decisions = tuple(
            BatchRecoveryDecision(
                batch_id=str(d["batch_id"]),
                decision=str(d["decision"]),
                reason_code=str(d["reason_code"]),
                reason=str(d.get("reason", "")),
                policy_version=int(d.get("policy_version", 0)),
                revision=int(d.get("revision", 0)),
                sequence=int(d.get("sequence", 0)),
                slot_count=int(d.get("slot_count", 0)),
                active_count=int(d.get("active_count", 0)),
                masked_count=int(d.get("masked_count", 0)),
                micro_batch_size=int(d.get("micro_batch_size", self._default_micro_batch_size)),
                checkpoint_id=str(restored_meta.get(str(d["batch_id"]), {}).get("checkpoint_id", d.get("checkpoint_id", ""))),
                recovered_revision=int(restored_meta.get(str(d["batch_id"]), {}).get("recovered_revision", d.get("recovered_revision", 0))),
                weights=_as_weight_tuple(d.get("weights", ())),
                bias=float(d.get("bias", 0.0)),
                step_count=int(d.get("step_count", 0)),
                verdict_status=str(d.get("verdict_status", "")),
                quarantined_corridors=tuple(d.get("quarantined_corridors", ())),
                restored=(d["decision"] == DECISION_RESTORE),
                detail=dict(d.get("detail", {})),
            )
            for d in decision_rows
        )

        return RecoveryResult(
            run_id=run_id,
            trigger_batch_id=trigger_batch_id,
            status="COMPLETED" if commit else "PLANNED",
            reason=reason,
            base_checkpoint_id=base_ckpt.checkpoint_id,
            base_weights=tuple(float(w) for w in base_ckpt.weights),
            base_bias=float(base_ckpt.bias),
            restored_batches=restored_ids,
            kept_frozen_batches=held_ids,
            decisions=decisions,
            alerts=tuple(alerts),
            weights=cur_w,
            bias=cur_b,
            step_count=cur_step,
            cumulative_loss=str(cur_loss),
            active_slots_total=cur_active_total,
            replayed_slots=replayed_slots,
            replayed_active_slots=replayed_active,
            elapsed_ms=elapsed_ms,
            created_at_ms=now_ms,
            persisted=commit,
        )

    # ------------------------------------------------------------------ helpers

    def _classify_hard_block(
        self, gid: str, record: BatchCommitRecord | None, policy: CompatibilityPolicy,
    ) -> tuple[str, str] | None:
        if record is not None and str(record.status) == "RETRACTED":
            return REASON_WITHDRAWN_TOMBSTONE, f"Batch '{gid}' is itself a withdrawn tombstone and must never be restored"
        if record is not None and int(record.policy_version) != int(policy.policy_version):
            return (
                REASON_POLICY_VERSION_INVALID,
                f"Batch '{gid}' is bound to policy v{record.policy_version} but the active rule is v{policy.policy_version}; "
                "after a rule rollback invalidated batches must not be restored",
            )
        if str(policy.status) != "ACTIVE":
            return REASON_POLICY_NOT_ACTIVE, f"Active policy v{policy.policy_version} has status '{policy.status}'; recovery halted"
        return None

    def _build_candidates(
        self,
        trigger: BatchCommitRecord,
        manifest_groups: dict[str, _GroupSpec],
    ) -> list[dict[str, Any]]:
        rows = self._ledger.list_batch_commits()
        status_by_id = {r.batch_id: r for r in rows}
        frozen = [r for r in rows if r.status == "FROZEN"]
        # Canonical replay order is the ledger commit (revision) order, never arrival order.
        frozen.sort(key=lambda r: (int(r.revision), str(r.batch_id)))
        candidates: list[dict[str, Any]] = []
        consumed: set[str] = set()
        for rec in frozen:
            group = manifest_groups.get(rec.batch_id)
            if group is not None:
                consumed.add(group.logical_id)
            candidates.append({"batch_id": rec.batch_id, "record": rec, "group": group, "source": "ledger"})
        extra = [gid for gid in manifest_groups if gid not in consumed]
        extra.sort(key=lambda gid: (manifest_groups[gid].order_hint, gid))
        for gid in extra:
            existing = status_by_id.get(gid)
            if existing is not None and existing.status != "FROZEN":
                # Already restored/committed (or withdrawn tombstone): a repeat recovery
                # run must not replay it as an additional optimizer step.
                continue
            candidates.append({"batch_id": gid, "record": existing, "group": manifest_groups[gid], "source": "manifest"})
        return candidates

    def _normalize_manifest(
        self, batches: Sequence[dict[str, Any]] | dict[str, Any] | None,
    ) -> dict[str, _GroupSpec]:
        if batches is None:
            return {}
        if isinstance(batches, dict):
            # {batch_id: payload_dict_or_slots} convenience mapping.
            items: list[dict[str, Any]] = []
            for key, value in batches.items():
                if isinstance(value, dict) and ("slots" in value or "pieces" in value):
                    items.append({"batch_id": str(key), **value})
                else:
                    items.append({"batch_id": str(key), "slots": value})
        else:
            items = list(batches)

        groups: dict[str, _GroupSpec] = {}
        order_cursor = 0

        def _merge(logical_id: str, slots: list[Any], mbs: int, order_hint: int, window: dict[str, int] | None) -> None:
            existing = groups.get(logical_id)
            if existing is None:
                groups[logical_id] = _GroupSpec(logical_id, list(slots), mbs, order_hint=order_hint, window=window)
            else:
                existing.slots.extend(slots)
                if existing.micro_batch_size <= self._default_micro_batch_size and mbs > self._default_micro_batch_size:
                    existing.micro_batch_size = mbs
                if existing.window is None and window is not None:
                    existing.window = window

        for item in items:
            if not isinstance(item, dict):
                raise RecoveryManifestError("Recovery manifest entries must be objects with 'batch_id' and 'slots'")
            logical_id = str(
                item.get("logical_batch_id") or item.get("group_id") or item.get("recovery_group")
                or item.get("parent_batch_id") or item.get("batch_id") or ""
            ).strip()
            if not logical_id:
                raise RecoveryManifestError("Recovery manifest entry is missing batch_id/group_id")
            mbs = int(item.get("micro_batch_size") or item.get("batch_size") or self._default_micro_batch_size)
            order_hint = int(item.get("order") or item.get("sequence") or order_cursor)
            order_cursor += 1
            window = self._window_from_item(item)

            pieces = item.get("pieces")
            if isinstance(pieces, (list, tuple)) and pieces:
                for piece_idx, piece in enumerate(pieces):
                    if not isinstance(piece, dict):
                        continue
                    piece_slots = list(piece.get("slots", ()) or ())
                    piece_mbs = int(piece.get("micro_batch_size") or mbs)
                    piece_order = int(piece.get("sequence") or piece_idx)
                    _merge(logical_id, piece_slots, piece_mbs, order_hint * 1000 + piece_order,
                           self._window_from_item(piece) or window)
            slots = list(item.get("slots", ()) or ())
            if slots:
                _merge(logical_id, slots, mbs, order_hint, window)
        return groups

    @staticmethod
    def _window_from_item(item: dict[str, Any]) -> dict[str, int] | None:
        if all(k in item for k in ("window_start_ms", "window_end_ms")):
            return {
                "window_start_ms": int(item["window_start_ms"]),
                "window_end_ms": int(item["window_end_ms"]),
                "late_grace_ms": int(item.get("late_grace_ms", 300_000)),
            }
        return None

    def _replay_group(
        self,
        *,
        logical_id: str,
        raw_slots: Sequence[Any],
        micro_batch_size: int,
        policy: CompatibilityPolicy,
        weights: Sequence[float],
        bias: float,
        step_count: int,
        window: dict[str, int] | None,
    ) -> _ReplayOutcome:
        epochs = [e for s in raw_slots if (e := _epoch_of(s)) is not None]
        if window is not None:
            wm = WindowWatermark(int(window["window_start_ms"]), int(window["window_end_ms"]), int(window.get("late_grace_ms", 300_000)))
        else:
            wm = WindowWatermark(min(epochs) if epochs else 0, max(epochs) if epochs else 0, 300_000)

        intake_rep = self._intake.ingest_batch(logical_id, raw_slots, wm, max(1, int(micro_batch_size)), policy.policy_version, False)
        accum = MatchGradAccumulator(policy, weights=weights, bias=bias, step_count=int(step_count))

        if not intake_rep.slices:
            norm = self._normalizer.normalize_batch(logical_id, (), policy)
            red = self._reducer.reduce_batch(norm, weights, bias, policy)
            accum.accumulate(red)
            step = accum.finalize_step(apply_weights=False)
            verdict = self._gate.evaluate_gate(red, step, policy)
            return _ReplayOutcome(step=step, reduction=red, verdict=verdict)

        global_moments = self._normalizer.merge_channel_moments(
            [self._normalizer.compute_channel_moments(sl.slots, policy) for sl in intake_rep.slices],
            policy.min_scale_floor,
        )
        slice_reds: list[Any] = []
        for idx, sl in enumerate(intake_rep.slices):
            norm_res = self._normalizer.normalize_batch(
                f"{logical_id}-s{idx}", sl.slots, policy, moments=global_moments,
            )
            red = self._reducer.reduce_batch(norm_res, accum.weights, accum.bias, policy)
            accum.accumulate(red)
            slice_reds.append(red)
        merged = self._reducer.merge_reductions(logical_id, slice_reds)
        step = accum.finalize_step(apply_weights=False)
        verdict = self._gate.evaluate_gate(merged, step, policy)
        return _ReplayOutcome(step=step, reduction=merged, verdict=verdict)

    @staticmethod
    def _decision_row(
        *, batch_id: str, decision: str, reason_code: str, reason: str, policy_version: int,
        revision: int, sequence: int, slot_count: int, active_count: int, masked_count: int,
        micro_batch_size: int, weights: Sequence[float], bias: float, step_count: int,
        verdict_status: str, corridors: Sequence[str], detail: dict[str, Any],
    ) -> dict[str, Any]:
        return {
            "batch_id": batch_id,
            "decision": decision,
            "reason_code": reason_code,
            "reason": reason,
            "policy_version": policy_version,
            "revision": revision,
            "sequence": sequence,
            "slot_count": slot_count,
            "active_count": active_count,
            "masked_count": masked_count,
            "micro_batch_size": micro_batch_size,
            "weights": tuple(float(w) for w in weights),
            "bias": float(bias),
            "step_count": int(step_count),
            "verdict_status": verdict_status,
            "quarantined_corridors": tuple(corridors),
            "detail": detail,
        }

    @staticmethod
    def _alert_row(alert: RecoveryAlert) -> dict[str, Any]:
        return {
            "severity": alert.severity,
            "code": alert.code,
            "event_type": alert.event_type or alert.code,
            "batch_id": alert.batch_id,
            "run_id": alert.run_id,
            "message": alert.message,
            "detail": alert.detail,
            "created_at_ms": alert.created_at_ms,
        }


# Descriptive aliases for alternative caller naming.
RecoveryService = BatchRecoveryService
WithdrawalRecoveryService = BatchRecoveryService
BatchRecoveryPlanner = BatchRecoveryService
RecoveryPlanner = BatchRecoveryService
RecoveryOrchestrator = BatchRecoveryService
BatchRecoveryOrchestrator = BatchRecoveryService
WithdrawalRecoveryPlanner = BatchRecoveryService
RecoveryExecutor = BatchRecoveryService

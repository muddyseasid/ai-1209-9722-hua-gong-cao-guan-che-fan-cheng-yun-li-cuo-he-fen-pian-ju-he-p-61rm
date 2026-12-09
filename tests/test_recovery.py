"""Tests for withdrawal-driven batch recovery, decision rules, parity, and budgets."""

from __future__ import annotations

import contextlib
import io
import json
import unittest

from tanker_backhaul import cli
from tanker_backhaul import TankerBackhaulCoordinator
from tanker_backhaul.batch_recovery import BatchRecoveryService as AliasBatchRecovery
from tanker_backhaul.corridor_parity_bench import CorridorParityBenchService
from tanker_backhaul.http_api import TankerHTTPApp
from tanker_backhaul.recovery import (
    BatchRecoveryService,
    RecoveryError,
    RecoveryNotFoundError,
    RecoveryService,
)
from tanker_backhaul.tanker_ledger_wal import BatchWithdrawnError, TankerLedgerStore


def _payload(bench: CorridorParityBenchService, batch_id: str, count: int, seed: int,
             *, micro_batch_size: int = 6, policy_version: int = 1) -> dict:
    slots = [s.to_dict() for s in bench.generate_sample_bids(count=count, seed=seed, policy_version=policy_version)]
    return {
        "batch_id": batch_id,
        "policy_version": policy_version,
        "micro_batch_size": micro_batch_size,
        "slots": slots,
    }


class TestWithdrawnBatchRejection(unittest.TestCase):
    def test_ledger_tombstone_rejects_resubmission(self) -> None:
        store = TankerLedgerStore(":memory:")
        try:
            store.commit_batch_checkpoint(
                "b-wd", 1, 0, "dig-wd", (0.1, 0.0, 0.0, 0.0), 0.0, 1, "0.1", 3, 3, 3, 0, {},
            )
            store.retract_late_batch("b-wd", reason="wash_misjudgment")
            with self.assertRaises(BatchWithdrawnError):
                store.commit_batch_checkpoint(
                    "b-wd", 1, 1, "dig-wd", (0.1, 0.0, 0.0, 0.0), 0.0, 1, "0.1", 3, 3, 3, 0, {},
                )
            record = store.get_batch_record("b-wd")
            self.assertEqual(record.status, "RETRACTED")
        finally:
            store.close()

    def test_coordinator_resubmit_raises_and_records_alert(self) -> None:
        coord = TankerBackhaulCoordinator(":memory:", default_micro_batch_size=6)
        bench = CorridorParityBenchService()
        try:
            payload = _payload(bench, "wd-1", 12, 501, micro_batch_size=5)
            coord.process_batch(payload)
            coord.retract_batch("wd-1", reason="wash_cert_misjudgment")
            with self.assertRaises(BatchWithdrawnError):
                coord.process_batch(dict(payload))
            alerts = coord.get_alerts(limit=50)["alerts"]
            codes = {a["code"] for a in alerts}
            self.assertIn("WITHDRAWN_BATCH_RESUBMISSION_REJECTED", codes)
            self.assertIn("BATCH_WITHDRAWN", codes)
        finally:
            coord.close()

    def test_http_resubmit_returns_409_batch_withdrawn(self) -> None:
        coord = TankerBackhaulCoordinator(":memory:", default_micro_batch_size=6)
        app = TankerHTTPApp(coord)
        bench = CorridorParityBenchService()
        try:
            payload = _payload(bench, "http-wd", 10, 502, micro_batch_size=5)
            body = json.dumps(payload).encode("utf-8")
            status, result = app.dispatch("POST", "/api/v1/tanker/batches", body)
            self.assertEqual(status, 200)
            retract_body = json.dumps({"batch_id": "http-wd", "reason": "audit"}).encode("utf-8")
            st_r, r_r = app.dispatch("POST", "/api/v1/tanker/batches/retract", retract_body)
            self.assertEqual(st_r, 200, r_r)
            st, payload_out = app.dispatch("POST", "/api/v1/tanker/batches", body)
            self.assertEqual(st, 409)
            self.assertEqual(payload_out["error"], "batch_withdrawn")
            st_a, alerts = app.dispatch("GET", "/api/v1/tanker/alerts?limit=20")
            self.assertEqual(st_a, 200)
            self.assertTrue(any(a["code"] == "WITHDRAWN_BATCH_RESUBMISSION_REJECTED" for a in alerts["alerts"]))
        finally:
            coord.close()


class TestRecoveryDecisionAndWeights(unittest.TestCase):
    def setUp(self) -> None:
        self.bench = CorridorParityBenchService()

    def _build_scenario(self) -> tuple[TankerBackhaulCoordinator, dict, dict, dict, dict]:
        coord = TankerBackhaulCoordinator(":memory:", default_micro_batch_size=6)
        base = _payload(self.bench, "rc-base", 18, 601, micro_batch_size=6)
        bad = _payload(self.bench, "rc-bad", 12, 602, micro_batch_size=5)
        good_a = _payload(self.bench, "rc-good-a", 20, 603, micro_batch_size=7)
        good_b = _payload(self.bench, "rc-good-b", 20, 604, micro_batch_size=4)
        coord.process_batch(base)
        coord.process_batch(bad)
        coord.process_batch(good_a)
        coord.process_batch(good_b)
        return coord, base, good_a, good_b, bad

    def _clean_reference(self, base: dict, good_a: dict, good_b: dict) -> tuple[list[float], float]:
        clean = TankerBackhaulCoordinator(":memory:", default_micro_batch_size=6)
        try:
            clean.process_batch({**base, "expected_revision": 0})
            clean.process_batch({**good_a, "expected_revision": 1})
            clean.process_batch({**good_b, "expected_revision": 2})
            state = clean.get_state()
            return list(state["checkpoint"]["weights"]), float(state["checkpoint"]["bias"])
        finally:
            clean.close()

    def test_system_restores_compliant_batches_and_rebuilds_matching_weights(self) -> None:
        coord, base, good_a, good_b, _bad = self._build_scenario()
        try:
            retract = coord.retract_batch("rc-bad", reason="wash_misjudgment")
            self.assertIn("rc-good-a", retract["frozen_batches"])
            self.assertIn("rc-good-b", retract["frozen_batches"])
            # Immediately after withdrawal weights revert to the uncontaminated base.
            base_state = coord.get_state()["checkpoint"]
            self.assertEqual(len(base_state["weights"]), 4)

            result = coord.recover_after_withdrawal("rc-bad", reason="test_recovery")
            self.assertEqual(result["status"], "COMPLETED")
            self.assertEqual(result["restored_batches"], ["rc-good-a", "rc-good-b"])
            self.assertEqual(result["kept_frozen_batches"], [])
            self.assertTrue(result["persisted"])

            ref_w, ref_b = self._clean_reference(base, good_a, good_b)
            max_diff = max(abs(a - b) for a, b in zip(result["weights"], ref_w))
            self.assertLessEqual(max_diff, 1e-12, f"recovery weights {result['weights']} vs clean {ref_w}")
            self.assertLessEqual(abs(result["bias"] - ref_b), 1e-12)

            state = coord.get_state()
            self.assertEqual([round(x, 12) for x in state["checkpoint"]["weights"]],
                             [round(x, 12) for x in ref_w])
            statuses = {c.batch_id: c.status for c in coord.ledger.list_batch_commits()}
            self.assertEqual(statuses["rc-good-a"], "COMMITTED")
            self.assertEqual(statuses["rc-good-b"], "COMMITTED")
            self.assertEqual(statuses["rc-bad"], "RETRACTED")
            # Withdrawal + recovery alerts were persisted.
            codes = {a.code for a in coord.recovery_service._ledger.list_alerts(limit=100)}
            self.assertIn("BATCH_WITHDRAWN", codes)
            self.assertIn("RECOVERY_COMPLETED", codes)
        finally:
            coord.close()

    def test_plan_does_not_mutate_ledger(self) -> None:
        coord, _base, _ga, _gb, _bad = self._build_scenario()
        try:
            coord.retract_batch("rc-bad")
            plan = coord.plan_recovery("rc-bad")
            self.assertEqual(plan["status"], "PLANNED")
            self.assertFalse(plan["persisted"])
            self.assertEqual(plan["restored_batches"], ["rc-good-a", "rc-good-b"])
            # No recovery run/checkpoint was persisted by a dry plan.
            self.assertEqual(coord.ledger.list_recovery_runs(), [])
            statuses = {c.batch_id: c.status for c in coord.ledger.list_batch_commits()}
            self.assertEqual(statuses["rc-good-a"], "FROZEN")
        finally:
            coord.close()

    def test_unknown_trigger_raises_not_found(self) -> None:
        store = TankerLedgerStore(":memory:")
        try:
            svc = BatchRecoveryService(store)
            with self.assertRaises(RecoveryNotFoundError):
                svc.recover("does-not-exist")
        finally:
            store.close()

    def test_recovery_alias_classes_are_same_implementation(self) -> None:
        self.assertIs(RecoveryService, BatchRecoveryService)
        self.assertIs(AliasBatchRecovery, BatchRecoveryService)


class TestShuffledSplitParity(unittest.TestCase):
    def setUp(self) -> None:
        self.bench = CorridorParityBenchService()

    def _split_manifest(self, good_a: dict, good_b: dict) -> list[dict]:
        import random

        pieces: list[dict] = []
        for gid, payload, piece_n in (("rc-good-a", good_a, 4), ("rc-good-b", good_b, 5)):
            slots = payload["slots"]
            chunk = (len(slots) + piece_n - 1) // piece_n
            for idx, start in enumerate(range(0, len(slots), chunk)):
                pieces.append({
                    "batch_id": f"{gid}-piece-{idx}",
                    "group_id": gid,
                    "sequence": idx,
                    "slots": slots[start : start + chunk],
                })
        random.Random(4242).shuffle(pieces)
        return pieces

    def test_shuffled_split_recovery_matches_whole_batch_chain(self) -> None:
        coord = TankerBackhaulCoordinator(":memory:", default_micro_batch_size=6)
        base = _payload(self.bench, "rc-base", 18, 701, micro_batch_size=6)
        bad = _payload(self.bench, "rc-bad", 12, 702, micro_batch_size=5)
        good_a = _payload(self.bench, "rc-good-a", 20, 703, micro_batch_size=7)
        good_b = _payload(self.bench, "rc-good-b", 20, 704, micro_batch_size=4)
        try:
            coord.process_batch(base)
            coord.process_batch(bad)
            coord.process_batch(good_a)
            coord.process_batch(good_b)
            coord.retract_batch("rc-bad")

            clean = TankerBackhaulCoordinator(":memory:", default_micro_batch_size=6)
            try:
                clean.process_batch({**base, "expected_revision": 0})
                clean.process_batch({**good_a, "expected_revision": 1})
                clean.process_batch({**good_b, "expected_revision": 2})
                ref = clean.get_state()["checkpoint"]["weights"]
            finally:
                clean.close()

            manifest = self._split_manifest(good_a, good_b)
            result = coord.recover_after_withdrawal("rc-bad", batches=manifest)
            self.assertEqual(result["restored_batches"], ["rc-good-a", "rc-good-b"])
            max_diff = max(abs(a - b) for a, b in zip(result["weights"], ref))
            self.assertLessEqual(max_diff, 1e-12, f"shuffled split diff={max_diff}")
        finally:
            coord.close()

    def test_single_logical_batch_split_pieces_equal_single_whole(self) -> None:
        slots = [s.to_dict() for s in self.bench.generate_sample_bids(count=36, seed=777, policy_version=1)]

        def ledger_with_cascade() -> TankerLedgerStore:
            store = TankerLedgerStore(":memory:")
            store.commit_batch_checkpoint("trig", 1, 0, "dt", (0.0, 0.0, 0.0, 0.0), 0.0, 1, "0", 0, 6, 6, 0, {})
            store.commit_batch_checkpoint("logical", 1, 1, "dl", (0.0, 0.0, 0.0, 0.0), 0.0, 1, "0", 0, 36, 36, 0, {})
            store.retract_late_batch("trig", reason="audit")
            return store

        split_store = ledger_with_cascade()
        whole_store = ledger_with_cascade()
        try:
            import random

            chunks = [slots[i : i + 9] for i in range(0, len(slots), 9)]
            pieces = [{"batch_id": f"p-{i}", "group_id": "logical", "slots": c} for i, c in enumerate(chunks)]
            random.Random(99).shuffle(pieces)
            split_res = BatchRecoveryService(split_store).recover("trig", pieces)
            whole_res = BatchRecoveryService(whole_store).recover(
                "trig", [{"batch_id": "logical", "slots": slots, "micro_batch_size": 8}],
            )
            self.assertEqual(split_res.restored_batches, ("logical",))
            self.assertEqual(whole_res.restored_batches, ("logical",))
            self.assertEqual(split_res.weights, whole_res.weights)
            self.assertEqual(split_res.bias, whole_res.bias)
        finally:
            split_store.close()
            whole_store.close()


class TestRollbackGuard(unittest.TestCase):
    def setUp(self) -> None:
        self.bench = CorridorParityBenchService()

    def test_rollback_invalidated_batches_are_not_restored(self) -> None:
        coord = TankerBackhaulCoordinator(":memory:", default_micro_batch_size=6)
        try:
            base = _payload(self.bench, "rb-base", 10, 801, micro_batch_size=5)
            bad = _payload(self.bench, "rb-bad", 8, 802, micro_batch_size=4)
            v2 = _payload(self.bench, "rb-v2", 10, 803, micro_batch_size=5, policy_version=2)
            coord.process_batch(base)
            base_weights = list(coord.get_state()["checkpoint"]["weights"])
            coord.process_batch(bad)
            coord.publish_policy({"rule_name": "guard-v2"})
            coord.process_batch(v2)
            rollback = coord.rollback_policy(1, reason="rule_rollback")
            self.assertIn("rb-v2", rollback["frozen_batches"])
            coord.retract_batch("rb-bad", reason="wash_misjudgment")

            result = coord.recover_after_withdrawal("rb-bad")
            self.assertEqual(result["restored_batches"], [])
            self.assertEqual(result["kept_frozen_batches"], ["rb-v2"])
            decision = result["decisions"][0]
            self.assertEqual(decision["batch_id"], "rb-v2")
            self.assertEqual(decision["decision"], "KEEP_FROZEN")
            self.assertEqual(decision["reason_code"], "POLICY_VERSION_INVALID")
            record = coord.ledger.get_batch_record("rb-v2")
            self.assertEqual(record.status, "FROZEN")
            self.assertEqual(list(result["weights"]), base_weights)
            codes = {a["code"] for a in coord.get_alerts(limit=100)["alerts"]}
            self.assertIn("POLICY_VERSION_INVALID", codes)
        finally:
            coord.close()

    def test_http_recovery_endpoint_reports_rollback_hold(self) -> None:
        coord = TankerBackhaulCoordinator(":memory:")
        app = TankerHTTPApp(coord)
        try:
            base = _payload(self.bench, "h-rb-base", 8, 811, micro_batch_size=4)
            bad = _payload(self.bench, "h-rb-bad", 8, 812, micro_batch_size=4)
            v2 = _payload(self.bench, "h-rb-v2", 8, 813, micro_batch_size=4, policy_version=2)
            for p in (base, bad):
                st, r = app.dispatch("POST", "/api/v1/tanker/batches", json.dumps(p).encode())
                self.assertEqual(st, 200, r)
            coord.publish_policy({"rule_name": "http-guard-v2"})
            st, r = app.dispatch("POST", "/api/v1/tanker/batches", json.dumps(v2).encode())
            self.assertEqual(st, 200, r)
            st, _ = app.dispatch("POST", "/api/v1/tanker/policies/rollback",
                                 json.dumps({"target_version": 1}).encode())
            self.assertEqual(st, 200)
            st, _ = app.dispatch("POST", "/api/v1/tanker/batches/retract",
                                 json.dumps({"batch_id": "h-rb-bad"}).encode())
            self.assertEqual(st, 200)
            st, rec = app.dispatch("POST", "/api/v1/tanker/recovery/run",
                                   json.dumps({"trigger_batch_id": "h-rb-bad"}).encode())
            self.assertEqual(st, 200, rec)
            self.assertIn("h-rb-v2", rec["kept_frozen_batches"])
            v2_decision = next(d for d in rec["decisions"] if d["batch_id"] == "h-rb-v2")
            self.assertEqual(v2_decision["reason_code"], "POLICY_VERSION_INVALID")
        finally:
            coord.close()


class TestRecoveryBenchBudget(unittest.TestCase):
    def test_restore_1000_orders_within_five_x_baseline(self) -> None:
        service = BatchRecoveryService(TankerLedgerStore(":memory:"))
        try:
            report = service.run_recovery_bench(items=1000, batch_size=50, budget_multiplier=5.0)
            self.assertEqual(report.items, 1000)
            self.assertEqual(report.restored_batches, report.logical_batches)
            self.assertGreater(report.restored_orders, 0)
            self.assertGreater(report.baseline_elapsed_ms, 0.0)
            self.assertGreater(report.baseline_peak_traced_kib, 0.0)
            self.assertLessEqual(report.elapsed_ratio, 5.0,
                                 f"time ratio {report.elapsed_ratio:.2f} exceeds 5x: {report.elapsed_ms:.1f} vs {report.baseline_elapsed_ms:.1f}")
            self.assertLessEqual(report.memory_ratio, 5.0,
                                 f"memory ratio {report.memory_ratio:.2f} exceeds 5x: {report.peak_traced_kib:.0f} vs {report.baseline_peak_traced_kib:.0f}")
            self.assertTrue(report.within_budget)
            # Absolute sanity: the whole 1000-order recovery stays sub-second in this env.
            self.assertLess(report.elapsed_ms, 2000.0)
        finally:
            service._ledger.close()

    def test_bench_rejects_non_positive_arguments(self) -> None:
        service = BatchRecoveryService(TankerLedgerStore(":memory:"))
        try:
            with self.assertRaises(ValueError):
                service.run_recovery_bench(items=0)
            with self.assertRaises(ValueError):
                service.run_recovery_bench(items=100, batch_size=0)
        finally:
            service._ledger.close()


class TestRecoveryHttpFlow(unittest.TestCase):
    def test_retract_then_recover_over_http_with_alerts(self) -> None:
        coord = TankerBackhaulCoordinator(":memory:", default_micro_batch_size=6)
        app = TankerHTTPApp(coord)
        bench = CorridorParityBenchService()
        try:
            base = _payload(bench, "http-rc-base", 14, 901, micro_batch_size=6)
            bad = _payload(bench, "http-rc-bad", 10, 902, micro_batch_size=5)
            good_a = _payload(bench, "http-rc-good-a", 16, 903, micro_batch_size=6)
            good_b = _payload(bench, "http-rc-good-b", 16, 904, micro_batch_size=5)
            for p in (base, bad, good_a, good_b):
                st, r = app.dispatch("POST", "/api/v1/tanker/batches", json.dumps(p).encode())
                self.assertEqual(st, 200, r)

            st, retract = app.dispatch(
                "POST", "/api/v1/tanker/batches/retract",
                json.dumps({"batch_id": "http-rc-bad", "reason": "wash_audit"}).encode(),
            )
            self.assertEqual(st, 200, retract)
            self.assertIn("http-rc-good-a", retract["frozen_batches"])

            clean = TankerBackhaulCoordinator(":memory:", default_micro_batch_size=6)
            try:
                clean.process_batch({**base})
                clean.process_batch({**good_a})
                clean.process_batch({**good_b})
                ref_w = clean.get_state()["checkpoint"]["weights"]
            finally:
                clean.close()

            st, rec = app.dispatch(
                "POST", "/api/v1/tanker/recovery/run",
                json.dumps({"trigger_batch_id": "http-rc-bad", "reason": "http_recovery"}).encode(),
            )
            self.assertEqual(st, 200, rec)
            self.assertEqual(rec["restored_batches"], ["http-rc-good-a", "http-rc-good-b"])
            self.assertLessEqual(max(abs(a - b) for a, b in zip(rec["weights"], ref_w)), 1e-12)

            st, state = app.dispatch("GET", "/api/v1/tanker/state")
            self.assertEqual(st, 200)
            self.assertLessEqual(max(abs(a - b) for a, b in zip(state["checkpoint"]["weights"], ref_w)), 1e-12)
            self.assertGreaterEqual(state["alert_count"], 2)

            st, alerts = app.dispatch("GET", "/api/v1/tanker/alerts?severity=WARNING")
            self.assertEqual(st, 200)
            self.assertTrue(all(a["severity"] == "WARNING" for a in alerts["alerts"]))
            self.assertIn("BATCH_WITHDRAWN", {a["code"] for a in alerts["alerts"]})

            # Unknown recovery trigger -> 404.
            st, missing = app.dispatch(
                "POST", "/api/v1/tanker/recovery/run",
                json.dumps({"trigger_batch_id": "ghost"}).encode(),
            )
            self.assertEqual(st, 404)
            self.assertEqual(missing["error"], "recovery_trigger_not_found")

            # Missing trigger field -> 400.
            st, bad_req = app.dispatch("POST", "/api/v1/tanker/recovery/run", b"{}")
            self.assertEqual(st, 400)
            self.assertEqual(bad_req["error"], "missing_trigger_batch_id")
        finally:
            coord.close()


class TestRecoveryCli(unittest.TestCase):
    def test_recover_demo_command_exits_zero_with_all_guarantees(self) -> None:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = cli.main(["recover"])
        self.assertEqual(rc, 0)
        report = json.loads(buf.getvalue())
        self.assertTrue(report["scenario_a_cascade_recovery"]["parity_with_clean_chain"])
        self.assertTrue(report["scenario_b_shuffled_split_parity"]["parity_with_whole_batch"])
        guard = report["scenario_c_rollback_guard"]
        self.assertEqual(guard["kept_frozen_batches"], ["rb-v2-rule"])
        self.assertTrue(guard["v2_batch_still_frozen"])
        self.assertTrue(report["scenario_d_withdrawn_resubmission"]["rejected"])

    def test_recover_bench_command_reports_within_budget(self) -> None:
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = cli.main(["recover-bench", "--items", "200", "--batch-size", "40"])
        self.assertEqual(rc, 0)
        report = json.loads(buf.getvalue())
        self.assertEqual(report["items_processed"], 200)
        self.assertTrue(report["within_budget"])
        self.assertLessEqual(report["elapsed_ratio"], 5.0)
        self.assertLessEqual(report["memory_ratio"], 5.0)


if __name__ == "__main__":
    unittest.main()

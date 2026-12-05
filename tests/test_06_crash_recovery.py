"""Crash in the mutation->receipt gap and durable recovery reconciliation."""

import json
import unittest
from pathlib import Path

from tests.support import TempState, NO_SLEEP
from delivery_executor.errors import SimulatedCrash
from delivery_executor.executor import bootstrap
from delivery_executor.queues import (
    enqueue_rollback_jobs,
    recover_operations,
    topology_from_name,
)
from delivery_executor.executor import CrashController
from delivery_executor.model import OP_SUCCEEDED, ResourceRef


class TestCrashRecovery(unittest.TestCase):
    def test_receipt_gap_crash_recovers_by_adopting_actual_state(self):
        ts = TempState()
        ts.seed(envs=("test",))
        marker = ts.path / "crash-marker.json"
        ts.ex.crash = CrashController(
            gap_coord="test/config/edge-gateway",
            hard_exit=False, marker_path=marker)

        rollback_ops = [o for o in ts.ex.ledger.list_operations("test")
                        if o["kind"] == "rollback"]
        self.assertEqual(rollback_ops, [])
        with self.assertRaises(SimulatedCrash):
            ts.ex.rollback("test")

        fired = ts.ex.crash.fired
        self.assertIsNotNone(fired)
        self.assertEqual(fired["coord"], "test/config/edge-gateway")
        self.assertTrue(marker.exists())
        self.assertEqual(json.loads(marker.read_text())["coord"],
                         "test/config/edge-gateway")

        rb_op = [o for o in ts.ex.ledger.list_operations("test")
                 if o["kind"] == "rollback"][-1]
        steps = {s["target_name"]: s for s in ts.ex.ledger.list_steps(rb_op["op_id"])}
        # The slow gateway is the last (seq 2) compensation step, left running.
        self.assertEqual(steps["edge-gateway"]["status"], "running")
        self.assertEqual(steps["background-worker"]["status"], "succeeded")
        self.assertEqual(steps["feature-flags"]["status"], "succeeded")
        # Exactly two receipts committed before the gap; gateway has none.
        rcpts = ts.ex.ledger.list_receipts(rb_op["op_id"])
        self.assertEqual(len(rcpts), 2)
        self.assertIsNone(
            ts.ex.ledger.successful_receipt_for_step(steps["edge-gateway"]["step_id"]))
        # But the resource mutation itself is durable: gateway already deleted.
        self.assertTrue(ts.ex.resources.is_absent(ResourceRef("test", "config", "edge-gateway")))
        self.assertTrue(ts.ex.resources.is_absent(ResourceRef("test", "config", "background-worker")))

        # Simulate process restart: brand-new executor over the same state dir.
        ts.close()
        ex2 = bootstrap(ts.path, latency_scale=0.0, sleeper=NO_SLEEP)
        try:
            report = recover_operations(ex2, topology="per-env")
            self.assertEqual(report["backfilled_jobs"], 1)
            self.assertEqual(report["reset_running_jobs"], 0)
            self.assertEqual(report["metrics"]["jobs_failed"], 0)
            self.assertEqual(report["metrics"]["jobs_done"], 1)

            op = ex2.ledger.get_operation(rb_op["op_id"])
            self.assertEqual(op["status"], OP_SUCCEEDED)
            final_steps = ex2.ledger.list_steps(rb_op["op_id"])
            self.assertTrue(all(s["status"] == "succeeded" for s in final_steps))

            final_rcpts = ex2.ledger.list_receipts(rb_op["op_id"])
            self.assertEqual(len(final_rcpts), 3)
            gw = [r for r in final_rcpts if r["resource_name"] == "edge-gateway"][0]
            self.assertEqual(gw["status"], "reconciled")
            self.assertEqual(
                json.loads(gw["raw_json"])["source"], "resource-reconcile")
            self.assertGreaterEqual(ex2.stats["state_adopted"], 1)

            for name in ("edge-gateway", "background-worker", "feature-flags"):
                self.assertTrue(
                    ex2.resources.is_absent(ResourceRef("test", "config", name)))
            audit = ex2.resources.audit_against_ledger(ex2.ledger)
            self.assertTrue(audit.ok, [v["detail"] for v in audit.violations])
        finally:
            ex2.ledger.close()
            ex2.resources.close()
        ts.cleanup()

    def test_running_queue_job_from_dead_worker_is_reset_and_drained(self):
        ts = TempState()
        ts.seed()
        plans = [ts.ex.plan_rollback("test"), ts.ex.plan_rollback("staging")]
        specs = topology_from_name("shared", 1)
        job_ids = enqueue_rollback_jobs(ts.ex.ledger, plans, specs)
        self.assertEqual(len(job_ids), 6)

        # A worker claimed the first job then died (hard crash semantics).
        claimed = ts.ex.ledger.claim_next(["shared-rollback"], worker_id="dead-w")
        self.assertIsNotNone(claimed)
        self.assertEqual(claimed["status"], "running")
        self.assertEqual(
            ts.ex.ledger.count_jobs(["shared-rollback"], ("running",)), 1)

        ts.close()
        ex2 = bootstrap(ts.path, latency_scale=0.0, sleeper=NO_SLEEP)
        try:
            report = recover_operations(ex2, topology="shared")
            self.assertEqual(report["reset_running_jobs"], 1)
            self.assertEqual(report["backfilled_jobs"], 0)
            m = report["metrics"]
            self.assertEqual(m["jobs_claimed"], 6)
            self.assertEqual(m["jobs_done"], 6)
            self.assertEqual(m["jobs_failed"], 0)

            for env_id in ("test", "staging"):
                ops = [o for o in ex2.ledger.list_operations(env_id)
                       if o["kind"] == "rollback"]
                self.assertTrue(ops)
                self.assertEqual(ops[-1]["status"], OP_SUCCEEDED)
                for name in ("edge-gateway", "background-worker", "feature-flags"):
                    self.assertTrue(
                        ex2.resources.is_absent(
                            ResourceRef(env_id, "config", name)))
            audit = ex2.resources.audit_against_ledger(ex2.ledger)
            self.assertTrue(audit.ok, [v["detail"] for v in audit.violations])
        finally:
            ex2.ledger.close()
            ex2.resources.close()
        ts.cleanup()

    def test_count_triggered_crash_targets_second_step(self):
        ts = TempState()
        ts.seed(envs=("test",))
        ts.ex.crash = CrashController(after_receipts=1, hard_exit=False)
        with self.assertRaises(SimulatedCrash):
            ts.ex.rollback("test")
        self.assertEqual(ts.ex.crash.fired["coord"],
                         "test/config/background-worker")
        ts.cleanup()


if __name__ == "__main__":
    unittest.main()

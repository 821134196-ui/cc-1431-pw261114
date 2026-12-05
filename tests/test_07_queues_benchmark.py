"""Queue topology mechanics and the subprocess benchmark matrix contract."""

import json
import shutil
import tempfile
import unittest
from pathlib import Path

from tests.support import TempState
from delivery_executor.benchmark import run_matrix
from delivery_executor.model import ResourceRef
from delivery_executor.queues import (
    QueueRunner,
    enqueue_rollback_jobs,
    topology_from_name,
)


class TestTopologySpecs(unittest.TestCase):
    def test_topology_names_and_worker_counts(self):
        shared = topology_from_name("shared")
        self.assertEqual([(s.queue_name, s.env_id, s.workers) for s in shared],
                         [("shared-rollback", None, 1)])
        pool2 = topology_from_name("shared-pool2")
        self.assertEqual(pool2[0].queue_name, "shared-rollback")
        self.assertEqual(pool2[0].workers, 2)
        per_env = topology_from_name("per-env")
        self.assertEqual({(s.queue_name, s.env_id, s.workers) for s in per_env},
                         {("q-test", "test", 1), ("q-staging", "staging", 1)})
        with self.assertRaises(ValueError):
            topology_from_name("bogus")


class TestQueueDrainScopes(unittest.TestCase):
    def _drain(self, topology):
        ts = TempState()
        try:
            ts.seed()
            plans = [ts.ex.plan_rollback("test"), ts.ex.plan_rollback("staging")]
            specs = topology_from_name(topology)
            enqueue_rollback_jobs(ts.ex.ledger, plans, specs)
            runner = QueueRunner(ts.ex.ledger, ts.ex, specs)
            runner.start()
            metrics = runner.drain()
            return ts, metrics, specs
        except Exception:
            ts.cleanup()
            raise

    def test_shared_queue_holds_all_six_jobs(self):
        ts, metrics, specs = self._drain("shared")
        try:
            summary = metrics.summary()
            self.assertEqual(summary["jobs_done"], 6)
            self.assertEqual(summary["jobs_failed"], 0)
            jobs = ts.ex.ledger.list_jobs()
            self.assertEqual({j["queue_name"] for j in jobs}, {"shared-rollback"})
            self.assertEqual(len(jobs), 6)
            self.assertEqual({j["env_id"] for j in jobs}, {"test", "staging"})
            self._assert_all_revoked_and_audit_ok(ts)
        finally:
            ts.cleanup()

    def test_per_env_queues_are_separated_three_jobs_each(self):
        ts, metrics, specs = self._drain("per-env")
        try:
            summary = metrics.summary()
            self.assertEqual(summary["jobs_done"], 6)
            self.assertEqual(summary["jobs_failed"], 0)
            jobs = ts.ex.ledger.list_jobs()
            by_q = {}
            for j in jobs:
                by_q.setdefault(j["queue_name"], []).append(j["env_id"])
            self.assertEqual(set(by_q), {"q-test", "q-staging"})
            self.assertEqual(sorted(by_q["q-test"]), ["test"] * 3)
            self.assertEqual(sorted(by_q["q-staging"]), ["staging"] * 3)
            # Metrics expose per-queue and per-env accounting.
            self.assertEqual(set(summary["per_queue"]), {"q-test", "q-staging"})
            self.assertEqual(summary["per_env"]["test"]["done"], 3)
            self.assertEqual(summary["per_env"]["staging"]["done"], 3)
            self._assert_all_revoked_and_audit_ok(ts)
        finally:
            ts.cleanup()

    def test_pool2_uses_two_workers_on_one_queue(self):
        ts, metrics, specs = self._drain("shared-pool2")
        try:
            self.assertEqual(specs[0].workers, 2)
            summary = metrics.summary()
            self.assertEqual(summary["jobs_done"], 6)
            self.assertEqual(summary["jobs_failed"], 0)
            self.assertEqual({j["queue_name"] for j in ts.ex.ledger.list_jobs()},
                             {"shared-rollback"})
            self._assert_all_revoked_and_audit_ok(ts)
        finally:
            ts.cleanup()

    def _assert_all_revoked_and_audit_ok(self, ts: TempState) -> None:
        for env_id in ("test", "staging"):
            for name in ("edge-gateway", "background-worker", "feature-flags"):
                self.assertTrue(
                    ts.ex.resources.is_absent(
                        ResourceRef(env_id, "config", name)))
        report = ts.ex.resources.audit_against_ledger(ts.ex.ledger)
        self.assertTrue(report.ok, [v["detail"] for v in report.violations])


class TestBenchmarkMatrixContract(unittest.TestCase):
    def test_run_matrix_one_rep_two_topologies_writes_reports(self):
        root = Path(tempfile.mkdtemp(prefix="de-bench-test-", dir="/tmp"))
        state_root = root / "state"
        reports_dir = root / "reports"
        try:
            report = run_matrix(
                repeats=1, latency_scale=1.0,
                state_root=state_root, reports_dir=reports_dir,
                topologies=("shared", "per-env"),
                report_name="unit-bench", write=True, progress=False)

            json_path = reports_dir / "unit-bench.json"
            md_path = reports_dir / "unit-bench.md"
            self.assertTrue(json_path.is_file())
            self.assertTrue(md_path.is_file())
            on_disk = json.loads(json_path.read_text(encoding="utf-8"))
            self.assertEqual(on_disk["config"]["repeats_per_topology"], 1)
            self.assertIn("shared", report["topologies"])
            self.assertIn("per-env", report["topologies"])
            self.assertTrue(report["conclusions"])

            for topo in ("shared", "per-env"):
                data = report["topologies"][topo]
                self.assertEqual(len(data["cases"]), 1)
                agg = data["aggregate"]
                self.assertTrue(agg["crash_faithful"], topo)
                self.assertTrue(agg["audit_scope_ok"], topo)
                case = data["cases"][0]
                self.assertEqual(case["crash"]["exit_code"], 77)
                self.assertEqual(case["crash"]["marker"]["coord"],
                                 "test/config/edge-gateway")
                self.assertTrue(case["audit_ok"])
                self.assertEqual(case["recovery"]["metrics"]["jobs_failed"], 0)
                # Exactly the in-doubt slow step is adopted from resource state.
                self.assertEqual(
                    case["recovery"]["executor_stats"]["state_adopted"], 1)

            # Topology-specific recovery cost shape:
            # shared  : the other env's trailing gateway job is still pending
            #           when the single worker crashes -> recovery mutates it.
            # per-env : staging's own queue finished before the test slow step
            #           crashed -> recovery only adopts the in-doubt test step.
            shared_case = report["topologies"]["shared"]["cases"][0]
            perenv_case = report["topologies"]["per-env"]["cases"][0]
            self.assertEqual(
                shared_case["recovery"]["executor_stats"]["mutations"], 1)
            self.assertEqual(
                perenv_case["recovery"]["executor_stats"]["mutations"], 0)
            # Crash recovery reset exactly the one job left running by exit 77.
            self.assertEqual(shared_case["recovery"]["reset_running_jobs"], 1)
            self.assertEqual(perenv_case["recovery"]["reset_running_jobs"], 1)

            md = md_path.read_text(encoding="utf-8")
            self.assertIn("共享队列", md)
            self.assertIn("分环境队列", md)
        finally:
            shutil.rmtree(root, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()

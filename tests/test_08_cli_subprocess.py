"""End-to-end CLI tests through real subprocesses (including hard crash)."""

import json
import shutil
import tempfile
import unittest
from pathlib import Path

from tests.support import run_cli, run_cli_json


class TestCliSubprocessFlow(unittest.TestCase):
    def setUp(self):
        self.root = Path(tempfile.mkdtemp(prefix="de-cli-test-", dir="/tmp"))
        self.state = self.root / "state"

    def tearDown(self):
        shutil.rmtree(self.root, ignore_errors=True)

    def test_init_identity_seed_and_identity_command(self):
        p = run_cli("init", "--state-dir", str(self.state), "--json")
        self.assertEqual(p.returncode, 0, p.stderr)
        init = json.loads(p.stdout[p.stdout.find("{"):])
        self.assertEqual({e["env_id"] for e in init["environments"]},
                         {"test", "staging"})

        p = run_cli("seed", "--state-dir", str(self.state),
                    "--latency-scale", "0", "--json")
        self.assertEqual(p.returncode, 0, p.stderr)
        seed = json.loads(p.stdout[p.stdout.find("{"):])
        self.assertEqual(len(seed["deploys"]), 2)
        self.assertTrue(all(d["status"] == "succeeded" for d in seed["deploys"]))

        p = run_cli("identity", "--state-dir", str(self.state), "--json")
        self.assertEqual(p.returncode, 0, p.stderr)
        ident = json.loads(p.stdout[p.stdout.find("{"):])
        uuids = {e["env_id"]: e["env_uuid"] for e in ident["environments"]}
        self.assertNotEqual(uuids["test"], uuids["staging"])
        self.assertTrue((self.state / "environment-identity.json").is_file())

    def test_hard_crash_then_recover_then_audit_via_cli(self):
        p = run_cli("seed", "--state-dir", str(self.state),
                    "--latency-scale", "0")
        self.assertEqual(p.returncode, 0, p.stderr)

        marker = self.state / "crash-marker.json"
        self.assertFalse(marker.exists())
        crash = run_cli(
            "rollback-concurrent", "--state-dir", str(self.state),
            "--topology", "shared", "--latency-scale", "0",
            "--crash-gap", "test/config/edge-gateway", "--hard-crash")
        # Hard crash exits with the injected code 77 (real os._exit).
        self.assertEqual(crash.returncode, 77,
                         f"stdout={crash.stdout[-500:]} stderr={crash.stderr[-800:]}")
        self.assertTrue(marker.exists())
        marker_data = json.loads(marker.read_text(encoding="utf-8"))
        self.assertEqual(marker_data["coord"], "test/config/edge-gateway")

        rec = run_cli("recover", "--state-dir", str(self.state),
                      "--topology", "shared", "--latency-scale", "0", "--json")
        self.assertEqual(rec.returncode, 0, rec.stderr)
        report = json.loads(rec.stdout[rec.stdout.find("{"):])
        self.assertEqual(report["reset_running_jobs"], 1)
        self.assertEqual(report["metrics"]["jobs_failed"], 0)
        self.assertEqual(report["metrics"]["jobs_done"], 2)  # in-doubt + trailing
        self.assertEqual(report["executor_stats"]["state_adopted"], 1)

        audit = run_cli_json("audit", "--state-dir", str(self.state))
        self.assertTrue(audit["ok"], audit.get("violations"))
        # Both namespaces fully revoked in the actual resource store.
        for env_id in ("test", "staging"):
            info = audit["per_env"][env_id]
            self.assertEqual(info["present"], 0)

    def test_strict_restore_wrong_context_exits_3_and_creates_nothing(self):
        p = run_cli("seed", "--state-dir", str(self.state), "--latency-scale", "0")
        self.assertEqual(p.returncode, 0, p.stderr)

        bk = run_cli("backup", "create", "--state-dir", str(self.state),
                     "--env", "test", "--json")
        self.assertEqual(bk.returncode, 0, bk.stderr)
        backup = json.loads(bk.stdout[bk.stdout.find("{"):])
        self.assertEqual(backup["origin"]["env_id"], "test")
        backup_path = backup["path"]
        self.assertTrue(Path(backup_path).is_file())

        refused = run_cli("restore", "--state-dir", str(self.state),
                          "--backup", backup_path,
                          "--context-env", "staging", "--strict-context", "--json")
        self.assertEqual(refused.returncode, 3)
        self.assertIn("restore refused", refused.stderr)
        self.assertIn("staging", refused.stderr)
        # No restore op persisted; resources still in seeded (present) state.
        audit = run_cli_json("audit", "--state-dir", str(self.state))
        self.assertTrue(audit["ok"])
        self.assertEqual(audit["per_env"]["test"]["present"], 3)

        # Non-strict with the same misleading context succeeds and stays scoped.
        ok = run_cli("restore", "--state-dir", str(self.state),
                     "--backup", backup_path,
                     "--context-env", "staging", "--json")
        self.assertEqual(ok.returncode, 0, ok.stderr)
        result = json.loads(ok.stdout[ok.stdout.find("{"):])
        self.assertEqual(result["scope_env"], "test")
        self.assertEqual(result["status"], "succeeded")

    def test_demo_scenario_passes_end_to_end(self):
        demo_state = self.root / "demo-state"
        reports = self.root / "reports"
        proc = run_cli("demo", "--state-dir", str(demo_state),
                       "--reports-dir", str(reports),
                       "--latency-scale", "0", timeout=300)
        self.assertEqual(proc.returncode, 0,
                         f"stdout tail:\n{proc.stdout[-2000:]}\nstderr:\n{proc.stderr[-2000:]}")
        report_path = reports / "demo-report.json"
        self.assertTrue(report_path.is_file())
        report = json.loads(report_path.read_text(encoding="utf-8"))
        self.assertTrue(report["all_passed"])
        checks = report["checks"]
        self.assertGreaterEqual(len(checks), 20)
        self.assertTrue(all(c["ok"] for c in checks),
                        [c for c in checks if not c["ok"]])


if __name__ == "__main__":
    unittest.main()

"""Rollback compensation scope verified against the actual resource store."""

import copy
import unittest

from tests.support import TempState
from delivery_executor.config import load_bundle
from delivery_executor.model import OP_SUCCEEDED, ResourceRef


def sha_map(resources, env_id):
    return {r["name"]: r["sha256"] for r in resources.snapshot_env(env_id)}


class TestRollbackScope(unittest.TestCase):
    def setUp(self):
        self.ts = TempState()

    def tearDown(self):
        self.ts.cleanup()

    def test_rollback_test_only_revokes_test_and_leaves_staging_untouched(self):
        seeded = self.ts.seed()
        staging_before = sha_map(self.ts.ex.resources, "staging")
        staging_rows_before = {
            c["name"]: (c["state"], c["content_sha256"], c["applied_by_op"])
            for c in self.ts.ex.resources.list_coordinates("staging")}

        rb = self.ts.ex.rollback("test")
        self.assertEqual(rb["status"], OP_SUCCEEDED)
        self.assertEqual(rb["env_id"], "test")

        # Actual resource state: test revoked, staging byte-identical.
        for name in ("edge-gateway", "background-worker", "feature-flags"):
            self.assertTrue(self.ts.ex.resources.is_absent(ResourceRef("test", "config", name)))
            row = self.ts.ex.resources.get_row(ResourceRef("staging", "config", name))
            self.assertEqual(row["state"], "present")
            self.assertEqual(row["content_sha256"], staging_before[name])
            self.assertEqual(row["applied_by_op"], seeded["deploys"]["staging"]["op_id"])
        staging_rows_after = {
            c["name"]: (c["state"], c["content_sha256"], c["applied_by_op"])
            for c in self.ts.ex.resources.list_coordinates("staging")}
        self.assertEqual(staging_rows_before, staging_rows_after)

        # Resource events of the rollback op touch test coordinates only.
        events = self.ts.ex.resources.events_for_op(rb["op_id"])
        self.assertEqual(len(events), 3)
        self.assertTrue(all(e["env_id"] == "test" for e in events))
        self.assertTrue(all(e["action"] == "delete" for e in events))

        report = self.ts.ex.resources.audit_against_ledger(self.ts.ex.ledger)
        self.assertTrue(report.ok, [v["detail"] for v in report.violations])
        rb_touched = next(t for t in report.touched if t["op_id"] == rb["op_id"])
        self.assertTrue(rb_touched["scope_ok"])
        self.assertEqual({c.split("/")[0] for c in rb_touched["coordinates"]}, {"test"})

    def test_rollback_restores_pre_image_for_redeployed_resource(self):
        self.ts.seed(envs=("test",))
        first_sha = sha_map(self.ts.ex.resources, "test")
        first_deploy = self.ts.ex.ledger.list_operations("test", OP_SUCCEEDED)[-1]

        # A newer bundle revision overwrites test config.
        newer = copy.deepcopy(load_bundle())
        newer["bundle_version"] = "2026.12.9999"
        newer["shared_params"]["template_revision"] = "2026.12"
        self.ts.ex.deploy("test", newer)
        self.assertNotEqual(sha_map(self.ts.ex.resources, "test"), first_sha)

        # Compensate the LATEST deploy -> its pre-image is the first bundle.
        rb = self.ts.ex.rollback("test")
        self.assertEqual(rb["status"], OP_SUCCEEDED)
        steps = self.ts.ex.ledger.list_steps(rb["op_id"])
        actions = {s["target_name"]: s["action"] for s in steps}
        self.assertTrue(all(a == "restore" for a in actions.values()), actions)
        restored_sha = sha_map(self.ts.ex.resources, "test")
        self.assertEqual(restored_sha, first_sha)
        # The rollback op compensates the newer deploy, not the original.
        self.assertEqual(rb["parent_op_id"],
                         [o for o in self.ts.ex.ledger.list_operations("test")
                          if o["kind"] == "deploy"][-1]["op_id"])
        # And explicitly compensating the original deploy deletes (no pre-image).
        rb_old = self.ts.ex.rollback("test", deploy_op_id=first_deploy["op_id"])
        self.assertEqual(rb_old["status"], OP_SUCCEEDED)
        self.assertTrue(all(
            self.ts.ex.resources.is_absent(ResourceRef("test", "config", name))
            for name in first_sha))

    def test_rollback_unknown_env_fails(self):
        with self.assertRaises(Exception):
            self.ts.ex.rollback("production")


if __name__ == "__main__":
    unittest.main()

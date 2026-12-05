"""Old-backup restore compensation is bound to the backup's origin environment."""

import copy
import json
import unittest

from tests.support import TempState
from delivery_executor.config import load_bundle
from delivery_executor.errors import (
    BackupIntegrityError,
    EnvironmentScopeMismatch,
    IdentityError,
)
from delivery_executor.model import OP_SUCCEEDED, ResourceRef


def sha_map(ex, env_id):
    return {r["name"]: r["sha256"]
            for r in ex.resources.snapshot_env(env_id)}


def bump_bundle():
    newer = copy.deepcopy(load_bundle())
    newer["bundle_version"] = "2026.12.9999"
    newer["shared_params"]["template_revision"] = "2026.12"
    return newer


class TestBackupRestoreScope(unittest.TestCase):
    def setUp(self):
        self.ts = TempState()
        self.ts.seed()

    def tearDown(self):
        self.ts.cleanup()

    def _backup_test(self):
        path, bundle = self.ts.ex.backups.create_backup("test", note="before-drift")
        self.assertEqual(bundle["origin"]["env_id"], "test")
        self.assertEqual(len(bundle["resources"]), 3)
        return path, bundle

    def test_wrong_context_non_strict_still_restores_origin_only(self):
        path, bundle = self._backup_test()
        backup_sha = {r["name"]: r["sha256"] for r in bundle["resources"]}

        # Drift only the test environment with a newer template revision.
        self.ts.ex.deploy("test", bump_bundle())
        self.assertNotEqual(sha_map(self.ts.ex, "test"), backup_sha)

        staging_before = sha_map(self.ts.ex, "staging")
        staging_op = self.ts.ex.ledger.list_operations("staging", OP_SUCCEEDED)[0]["op_id"]
        staging_writer = {
            c["name"]: c["applied_by_op"]
            for c in self.ts.ex.resources.list_coordinates("staging")}
        self.assertTrue(all(v == staging_op for v in staging_writer.values()))

        # Ambient/context says staging -- the dangerous confusion case.
        op, plan = self.ts.ex.restore_backup(
            path, context_env="staging", strict_context=False)
        self.assertEqual(plan.scope_env_id, "test")
        self.assertEqual(op["env_id"], "test")
        self.assertEqual(op["kind"], "restore")
        self.assertEqual(op["status"], OP_SUCCEEDED)
        self.assertIn("staging", op["params"]["context_env"])
        # Test resources are back to the backup snapshot byte-for-byte.
        self.assertEqual(sha_map(self.ts.ex, "test"), backup_sha)
        # Staging never touched.
        self.assertEqual(sha_map(self.ts.ex, "staging"), staging_before)
        self.assertEqual(
            {c["name"]: c["applied_by_op"]
             for c in self.ts.ex.resources.list_coordinates("staging")},
            staging_writer)

        report = self.ts.ex.resources.audit_against_ledger(self.ts.ex.ledger)
        self.assertTrue(report.ok, [v["detail"] for v in report.violations])
        restore_touched = next(t for t in report.touched if t["op_id"] == op["op_id"])
        self.assertTrue(restore_touched["scope_ok"])
        self.assertEqual({c.split("/")[0] for c in restore_touched["coordinates"]},
                         {"test"})

    def test_strict_context_mismatch_refuses_without_any_restore(self):
        path, _ = self._backup_test()
        before_ops = len(self.ts.ex.ledger.list_operations())
        with self.assertRaises(EnvironmentScopeMismatch):
            self.ts.ex.restore_backup(
                path, context_env="staging", strict_context=True)
        after_ops = self.ts.ex.ledger.list_operations()
        self.assertEqual(len(after_ops), before_ops)
        self.assertFalse(any(o["kind"] == "restore" for o in after_ops))
        # Backup itself remains verifiable and untouched.
        self.ts.ex.backups.load_verified(path)

    def test_tampered_backup_fails_checksum(self):
        path, _ = self._backup_test()
        data = json.loads(path.read_text(encoding="utf-8"))
        data["note"] = "tampered-note"  # core field -> checksum mismatch
        path.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
        with self.assertRaises(BackupIntegrityError):
            self.ts.ex.backups.load_verified(path)
        with self.assertRaises(BackupIntegrityError):
            self.ts.ex.restore_backup(path, context_env="test")

    def test_backup_from_foreign_state_identity_is_rejected(self):
        path, bundle = self._backup_test()
        # A brand-new state directory has freshly generated env uuids AND a
        # different receipt/backup signing key.
        other = TempState()
        try:
            other.seed(envs=("test",))
            foreign_uuid = other.ex.require_env("test")["env_uuid"]
            self.assertNotEqual(foreign_uuid, bundle["origin"]["env_uuid"])

            # Layer 1: the foreign state's key cannot verify the HMAC envelope.
            with self.assertRaises(BackupIntegrityError):
                other.ex.restore_backup(path, context_env="test")

            # Layer 2: even with the envelope verified by its origin key, the
            # restore planner binds the backup origin uuid to the REGISTERED
            # identity and refuses a different environment identity.
            verified = self.ts.ex.backups.load_verified(path)
            with self.assertRaises(IdentityError):
                other.ex.backups.build_restore_plan(
                    verified, context_env="test")
            # No restore op was created in the foreign ledger.
            self.assertFalse(
                any(o["kind"] == "restore"
                    for o in other.ex.ledger.list_operations()))
        finally:
            other.cleanup()

    def test_staging_origin_restore_under_test_context(self):
        path, bundle = self.ts.ex.backups.create_backup("staging", note="stg-backup")
        backup_sha = {r["name"]: r["sha256"] for r in bundle["resources"]}
        self.ts.ex.deploy("staging", bump_bundle())
        test_before = sha_map(self.ts.ex, "test")

        op, plan = self.ts.ex.restore_backup(
            path, context_env="test", strict_context=False)
        self.assertEqual(plan.scope_env_id, "staging")
        self.assertEqual(op["env_id"], "staging")
        self.assertEqual(sha_map(self.ts.ex, "staging"), backup_sha)
        self.assertEqual(sha_map(self.ts.ex, "test"), test_before)
        # Every restore event belongs to staging coordinates.
        events = self.ts.ex.resources.events_for_op(op["op_id"])
        self.assertTrue(events)
        self.assertTrue(all(e["env_id"] == "staging" for e in events))


if __name__ == "__main__":
    unittest.main()

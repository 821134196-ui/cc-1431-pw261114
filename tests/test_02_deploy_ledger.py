"""Deployment persists operation, steps and signed receipts atomically."""

import json
import unittest

from tests.support import TempState
from delivery_executor.model import OP_SUCCEEDED, RCPT_SUCCEEDED, Receipt, ResourceRef
from delivery_executor.receipts import ReceiptSigner


class TestDeployLedger(unittest.TestCase):
    def setUp(self):
        self.ts = TempState()

    def tearDown(self):
        self.ts.cleanup()

    def test_deploy_creates_op_steps_and_signed_receipts(self):
        seeded = self.ts.seed(envs=("test",))
        op = seeded["deploys"]["test"]
        self.assertEqual(op["status"], OP_SUCCEEDED)
        steps = self.ts.ex.ledger.list_steps(op["op_id"])
        self.assertEqual(len(steps), 3)
        self.assertEqual([s["seq"] for s in steps], [0, 1, 2])
        for step in steps:
            self.assertEqual(step["status"], "succeeded")
            self.assertEqual(step["env_id"], "test")
            self.assertTrue(step["env_uuid"])

        receipts = self.ts.ex.ledger.list_receipts(op["op_id"])
        self.assertEqual(len(receipts), 3)
        signer = ReceiptSigner(self.ts.ex.key)
        for row in receipts:
            rcpt = Receipt.from_dict(json.loads(row["raw_json"]))
            self.assertEqual(rcpt.status, RCPT_SUCCEEDED)
            self.assertTrue(signer.verify(rcpt), "receipt signature must verify")
            self.assertEqual(rcpt.env_id, "test")
            self.assertEqual(rcpt.env_uuid, self.ts.ex.require_env("test")["env_uuid"])
            self.assertIsNotNone(rcpt.after_sha256)

        # Resource store reflects the deploy and records the last writer.
        for step in steps:
            ref = self.ts.ex.resources.get_row(ResourceRef(
                "test", step["plan"]["kind"], step["plan"]["name"]))
            self.assertEqual(ref["state"], "present")
            self.assertEqual(ref["applied_by_op"], op["op_id"])

        report = self.ts.ex.resources.audit_against_ledger(self.ts.ex.ledger)
        self.assertTrue(report.ok, [v["detail"] for v in report.violations])

    def test_deploy_history_survives_new_executor_instance(self):
        self.ts.seed()
        self.ts.close()
        from delivery_executor.executor import open_executor
        ex2 = open_executor(self.ts.path)
        ops = ex2.ledger.list_operations()
        self.assertEqual(len(ops), 2)
        receipts = ex2.ledger.list_receipts()
        self.assertEqual(len(receipts), 6)
        report = ex2.resources.audit_against_ledger(ex2.ledger)
        self.assertTrue(report.ok)
        ex2.ledger.close()
        ex2.resources.close()

    def test_tampered_receipt_signature_fails_verification(self):
        self.ts.seed(envs=("test",))
        row = self.ts.ex.ledger.list_receipts(env_id="test")[0]
        import json
        env = json.loads(row["raw_json"])
        env["after_sha256"] = "deadbeef" * 8
        result = self.ts.ex.ingester.ingest_dict(env, arrived_via_env="test")
        self.assertFalse(result.accepted)
        self.assertEqual(result.reason, "bad_signature")


if __name__ == "__main__":
    unittest.main()

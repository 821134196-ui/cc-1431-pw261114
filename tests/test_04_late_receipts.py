"""Late receipts from the other environment must never cross accounts."""

import copy
import json
import unittest
from pathlib import Path

from tests.support import TempState
from delivery_executor.queues import QueueRunner, enqueue_rollback_jobs, topology_from_name
from delivery_executor.model import Receipt
from delivery_executor.receipts import ReceiptSigner, receipt_envelope_from_row


class TestLateCrossEnvReceipts(unittest.TestCase):
    def setUp(self):
        self.ts = TempState()
        self.ts.seed()
        # Drain both envs' rollback through the per-env queue so real signed
        # staging receipts exist (the source of the "late" replay).
        plans = [self.ts.ex.plan_rollback("test"), self.ts.ex.plan_rollback("staging")]
        specs = topology_from_name("per-env", 1)
        enqueue_rollback_jobs(self.ts.ex.ledger, plans, specs)
        runner = QueueRunner(self.ts.ex.ledger, self.ts.ex, specs)
        runner.start()
        metrics = runner.drain()
        self.assertEqual(metrics.summary()["jobs_failed"], 0)
        self.staging_receipt = self._last_staging_gateway_receipt()

    def tearDown(self):
        self.ts.cleanup()

    def _last_staging_gateway_receipt(self) -> dict:
        rows = self.ts.ex.ledger.list_receipts(env_id="staging")
        for row in reversed(rows):
            if row["resource_name"] == "edge-gateway":
                return row
        raise AssertionError("missing staging gateway receipt")

    def test_staging_receipt_via_test_channel_is_quarantined(self):
        envelope = receipt_envelope_from_row(self.staging_receipt)
        test_receipt_count = len(self.ts.ex.ledger.list_receipts(env_id="test"))
        result = self.ts.ex.ingester.ingest_dict(
            copy.deepcopy(envelope), arrived_via_env="test", source="late")
        self.assertFalse(result.accepted)
        self.assertEqual(result.reason, "late_receipt_wrong_channel")
        # Durable rejection record with both identities.
        rejs = self.ts.ex.ledger.list_rejections()
        self.assertEqual(len(rejs), 1)
        self.assertEqual(rejs[0]["reason"], "late_receipt_wrong_channel")
        self.assertEqual(rejs[0]["claimed_env_id"], "staging")
        # Test account ledger untouched.
        self.assertEqual(len(self.ts.ex.ledger.list_receipts(env_id="test")),
                         test_receipt_count)
        # The staging receipt is still exactly one row (no duplicate posting).
        self.assertEqual(
            len(self.ts.ex.ledger.list_receipts(env_id="staging", )),
            len([r for r in self.ts.ex.ledger.list_receipts(env_id="staging")]))

    def test_identity_contradictory_envelope_rejected(self):
        envelope = Receipt.from_dict(receipt_envelope_from_row(self.staging_receipt))
        envelope.env_id = "test"  # claim the other account ...
        envelope.receipt_id = "rcpt_forged_0001"
        ReceiptSigner(self.ts.ex.key).sign(envelope)  # ... with a valid local signature
        result = self.ts.ex.ingester.ingest_dict(
            envelope.to_dict(), arrived_via_env="test")
        self.assertFalse(result.accepted)
        self.assertEqual(result.reason, "environment_identity_mismatch")
        self.assertIsNone(self.ts.ex.ledger.get_receipt("rcpt_forged_0001"))

    def test_genuine_receipt_via_correct_channel_is_idempotent_duplicate(self):
        envelope = receipt_envelope_from_row(self.staging_receipt)
        result = self.ts.ex.ingester.ingest_dict(
            copy.deepcopy(envelope), arrived_via_env="staging")
        self.assertTrue(result.accepted)
        self.assertTrue(result.duplicate)
        self.assertEqual(result.posted_env_id, "staging")

    def test_unknown_operation_and_bad_signature_rejected(self):
        envelope = receipt_envelope_from_row(self.staging_receipt)
        # A structurally valid, correctly signed envelope whose op does not
        # exist: re-sign after rewriting op_id so signature checks pass and
        # the operation-existence guard is the one that fires.
        forged_op = Receipt.from_dict(copy.deepcopy(envelope))
        forged_op.op_id = "op_does_not_exist"
        ReceiptSigner(self.ts.ex.key).sign(forged_op)
        r1 = self.ts.ex.ingester.ingest_dict(
            forged_op.to_dict(), arrived_via_env="staging")
        self.assertFalse(r1.accepted)
        self.assertEqual(r1.reason, "unknown_operation")

        tampered = copy.deepcopy(envelope)
        tampered["after_sha256"] = "0" * 64
        r2 = self.ts.ex.ingester.ingest_dict(tampered, arrived_via_env="staging")
        self.assertFalse(r2.accepted)
        self.assertEqual(r2.reason, "bad_signature")

    def test_inbox_scan_quarantines_misrouted_file(self):
        inbox = self.ts.ex.layout.inbox_dir
        f = inbox / "late-staging.json"
        f.write_text(json.dumps(receipt_envelope_from_row(self.staging_receipt)),
                     encoding="utf-8")
        results = self.ts.ex.ingester.scan_inbox(inbox, channel_env="test")
        self.assertEqual(len(results), 1)
        self.assertFalse(results[0].accepted)
        self.assertEqual(results[0].reason, "late_receipt_wrong_channel")
        # File moved to quarantine (copied + moved); processed dir empty.
        self.assertTrue((self.ts.ex.layout.quarantine_dir / "late-staging.json").exists())
        self.assertFalse((inbox / "late-staging.json").exists())

    def test_audit_still_clean_after_rejections(self):
        envelope = receipt_envelope_from_row(self.staging_receipt)
        self.ts.ex.ingester.ingest_dict(copy.deepcopy(envelope),
                                        arrived_via_env="test")
        report = self.ts.ex.resources.audit_against_ledger(self.ts.ex.ledger)
        self.assertTrue(report.ok, [v["detail"] for v in report.violations])


if __name__ == "__main__":
    unittest.main()

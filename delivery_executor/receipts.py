"""Receipt construction, verification and the cross-environment intake guard.

A receipt is the per-step acknowledgement persisted alongside the step and
the environment identity.  The :class:`ReceiptIngester` is the only entry
point for receipts arriving asynchronously (inbox files / queue callbacks).
It enforces, in order:

1. signature / shape;
2. the referenced operation and step exist;
3. the receipt's ``(env_id, env_uuid)`` equals the operation's binding and
   the step's binding -- a late receipt from the OTHER environment can never
   be posted to this environment's account;
4. if it arrived through a channel bound to a specific environment
   (``arrived_via_env``), the channel identity must match too -- a misrouted
   late receipt is quarantined, never silently booked;
5. idempotent duplicate delivery.

Rejected envelopes are persisted in ``receipt_rejections`` and (when ingested
from a directory) copied to the quarantine directory.
"""

from __future__ import annotations

import json
import shutil
from pathlib import Path
from typing import Any

from .errors import BackupIntegrityError  # noqa: F401  (kept for callers' convenience)
from .ids import new_id, now_ts, sign_fields, verify_signature
from .ledger import Ledger
from .model import (
    RCPT_SUCCEEDED,
    RCPT_RECONCILED,
    Receipt,
    IngestResult,
)
from .resources import ResourceStore


class ReceiptSigner:
    def __init__(self, key: bytes):
        self.key = key

    def sign(self, receipt: Receipt) -> Receipt:
        receipt.signature = sign_fields(self.key, receipt.signing_fields())
        return receipt

    def verify(self, receipt: Receipt) -> bool:
        return verify_signature(self.key, receipt.signing_fields(), receipt.signature)


class ReceiptIngester:
    """Validate and book incoming receipt envelopes."""

    def __init__(
        self,
        ledger: Ledger,
        resources: ResourceStore | None = None,
        key: bytes | None = None,
        *,
        quarantine_dir: str | Path | None = None,
        source: str = "inbox",
    ):
        self.ledger = ledger
        self.resources = resources
        self.signer = ReceiptSigner(key) if key is not None else None
        self.quarantine_dir = Path(quarantine_dir) if quarantine_dir else None
        self.source = source
        self.msg_counter = 0

    # -- construction (used by the executor) -------------------------------

    def build_receipt(
        self,
        *,
        op: dict[str, Any],
        step: dict[str, Any],
        status: str,
        action: str,
        ref_dict: dict[str, str],
        attempt: int,
        before_sha256: str | None,
        after_sha256: str | None,
        source: str = "executor",
        envelope_id: str | None = None,
        produced_at: float | None = None,
        receipt_id: str | None = None,
    ) -> Receipt:
        receipt = Receipt(
            receipt_id=receipt_id or new_id("rcpt"),
            env_id=op["env_id"],
            env_uuid=op["env_uuid"],
            op_id=op["op_id"],
            step_id=step["step_id"],
            seq=step["seq"],
            status=status,
            action=action,
            resource=ref_dict,
            attempt=attempt,
            produced_at=produced_at or now_ts(),
            source=source,
            before_sha256=before_sha256,
            after_sha256=after_sha256,
            envelope_id=envelope_id,
        )
        if self.signer is not None:
            self.signer.sign(receipt)
        return receipt

    # -- intake --------------------------------------------------------------

    def ingest_dict(
        self,
        envelope: dict[str, Any],
        *,
        arrived_via_env: str | None = None,
        source: str | None = None,
        path: str | Path | None = None,
    ) -> IngestResult:
        """Validate one receipt envelope and book it if (and only if) in scope."""
        source = source or self.source
        # Each ARRIVAL is a distinct inbox message even when it carries the
        # same receipt (a late receipt may be re-delivered through another
        # channel); the receipt's own id lives inside the envelope.
        msg_id = new_id("msg")
        self.msg_counter += 1

        def reject(reason: str, detail: dict[str, Any]) -> IngestResult:
            self.ledger.add_inbox_message(
                msg_id=msg_id, source=source, payload=envelope, status="rejected",
                channel_env=arrived_via_env, path=str(path) if path else None,
                reason=reason,
            )
            self.ledger.add_rejection(
                msg_id=msg_id, channel_env=arrived_via_env,
                claimed_env_id=envelope.get("env_id"),
                claimed_env_uuid=envelope.get("env_uuid"),
                op_id=envelope.get("op_id"), step_id=envelope.get("step_id"),
                reason=reason, detail=detail,
            )
            if self.quarantine_dir and path is not None and Path(path).exists():
                self._quarantine_file(Path(path), reason)
            return IngestResult(
                accepted=False, reason=reason,
                receipt_id=envelope.get("receipt_id"),
                posted_env_id=None, detail=detail,
            )

        # 1. shape + signature ------------------------------------------------
        try:
            receipt = Receipt.from_dict(envelope)
        except (KeyError, TypeError, ValueError) as exc:
            return reject("malformed_receipt", {"error": str(exc)})

        if self.signer is not None and not self.signer.verify(receipt):
            return reject("bad_signature", {
                "receipt_id": receipt.receipt_id,
                "expected_signature": "verified-failed",
            })

        # 2. operation / step existence ---------------------------------------
        op = self.ledger.get_operation(receipt.op_id)
        if op is None:
            return reject("unknown_operation", {
                "op_id": receipt.op_id, "claimed_env": receipt.env_id,
            })
        step = self.ledger.get_step(receipt.step_id)
        if step is None or step["op_id"] != receipt.op_id:
            return reject("unknown_step", {
                "step_id": receipt.step_id, "op_id": receipt.op_id,
            })

        # 3. identity binding -- the core cross-account guard -----------------
        identity_detail = {
            "receipt_env_id": receipt.env_id,
            "receipt_env_uuid": receipt.env_uuid,
            "op_env_id": op["env_id"],
            "op_env_uuid": op["env_uuid"],
            "step_env_id": step["env_id"],
            "arrived_via_env": arrived_via_env,
        }
        if (
            receipt.env_id != op["env_id"]
            or receipt.env_uuid != op["env_uuid"]
            or receipt.env_id != step["env_id"]
            or receipt.env_uuid != step["env_uuid"]
        ):
            return reject("environment_identity_mismatch", identity_detail)

        # 4. channel routing guard --------------------------------------------
        if arrived_via_env is not None and arrived_via_env != receipt.env_id:
            return reject("late_receipt_wrong_channel", {
                **identity_detail,
                "expected_channel_env": receipt.env_id,
                "actual_channel_env": arrived_via_env,
            })

        # resource coordinate must agree with the step plan target
        plan = step.get("plan") or {}
        if (
            receipt.resource.get("env_id") != step["env_id"]
            or receipt.resource.get("kind") != plan.get("kind")
            or receipt.resource.get("name") != plan.get("name")
        ):
            return reject("resource_scope_mismatch", {
                "receipt_resource": receipt.resource,
                "step_target": {"env_id": step["env_id"], "kind": plan.get("kind"),
                                "name": plan.get("name")},
            })

        # 5. idempotent duplicate ---------------------------------------------
        if self.ledger.receipt_id_exists(receipt.receipt_id):
            self.ledger.add_inbox_message(
                msg_id=msg_id, source=source, payload=envelope, status="duplicate",
                channel_env=arrived_via_env, path=str(path) if path else None,
                reason="receipt_id already booked",
            )
            return IngestResult(
                accepted=True, reason="duplicate_already_booked",
                receipt_id=receipt.receipt_id, posted_env_id=receipt.env_id,
                duplicate=True,
            )

        # Book the receipt into the environment account it is bound to.
        self.ledger.commit_step_receipt(step, receipt.to_dict())
        # If the step was left running (late receipt closes an in-doubt step),
        # commit_step_receipt already moved it to succeeded.
        self.ledger.add_inbox_message(
            msg_id=msg_id, source=source, payload=envelope, status="accepted",
            channel_env=arrived_via_env, path=str(path) if path else None,
            reason="booked",
        )
        return IngestResult(
            accepted=True, reason="accepted",
            receipt_id=receipt.receipt_id, posted_env_id=receipt.env_id,
        )

    def ingest_file(self, path: str | Path, *, arrived_via_env: str | None = None) -> IngestResult:
        path = Path(path)
        envelope = json.loads(path.read_text(encoding="utf-8"))
        return self.ingest_dict(envelope, arrived_via_env=arrived_via_env, path=path)

    def scan_inbox(self, inbox_dir: str | Path, *, channel_env: str | None = None
                   ) -> list[IngestResult]:
        """Process every ``*.json`` in ``inbox_dir``; move files on completion."""
        inbox = Path(inbox_dir)
        results: list[IngestResult] = []
        processed = inbox / "processed"
        processed.mkdir(parents=True, exist_ok=True)
        for path in sorted(inbox.glob("*.json")):
            result = self.ingest_file(path, arrived_via_env=channel_env)
            results.append(result)
            dest_dir = processed if result.accepted else self.quarantine_dir or processed
            dest_dir.mkdir(parents=True, exist_ok=True)
            shutil.move(str(path), str(dest_dir / path.name))
        return results

    def _quarantine_file(self, path: Path, reason: str) -> None:
        assert self.quarantine_dir is not None
        self.quarantine_dir.mkdir(parents=True, exist_ok=True)
        dest = self.quarantine_dir / path.name
        try:
            shutil.copy2(path, dest)
            marker = dest.with_suffix(dest.suffix + ".reason.txt")
            marker.write_text(f"{reason}\nat={now_ts()}\n", encoding="utf-8")
        except OSError:
            pass


def receipt_envelope_from_row(row: dict[str, Any]) -> dict[str, Any]:
    """Reconstruct a signed envelope dict from a persisted receipts row."""
    return json.loads(row["raw_json"])

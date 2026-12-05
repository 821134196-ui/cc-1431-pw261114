"""The local execution engine.

The executor turns a rendered template bundle or a backup restore plan into
ordered steps, executes each step against :class:`ResourceStore`, and persists
a signed receipt for every step in :class:`Ledger` -- both carrying the
environment identity.  Step execution is idempotent and starts from an
actual-state check, which is what makes crash recovery safe: a step whose
resource effect landed but whose receipt did not is adopted from the real
resource state instead of being blindly re-applied.
"""

from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any, Callable

from .backup import BackupService, RestorePlan
from .config import StateLayout, load_bundle, render_bundle
from .errors import (
    EnvironmentScopeMismatch,
    ExecutorError,
    SimulatedCrash,
    UnknownOperationError,
    UnknownStepError,
)
from .ids import load_or_create_key, new_id, now_ts, atomic_write_json, sha256_text
from .ledger import Ledger
from .model import (
    ENVIRONMENTS,
    OP_FAILED,
    OP_RUNNING,
    OP_SUCCEEDED,
    RCPT_RECONCILED,
    RCPT_SUCCEEDED,
    ST_FAILED,
    ST_RUNNING,
    ResourceRef,
)
from .receipts import ReceiptIngester
from .resources import ResourceStore

#: Default simulated provider latency (seconds) per compensation/apply step.
DEFAULT_STEP_LATENCY_S = 0.012
#: The deliberately slow test-side gateway compensation (used by the queue
#: benchmark to expose head-of-line blocking in a shared queue).
SLOW_COORD = ("test", "config", "edge-gateway")
SLOW_LATENCY_S = 0.26

MutationHook = Callable[[ResourceRef, str, int], None]
LatencyProfile = Callable[[str, dict[str, Any]], float]


def default_latency(env_id: str, step: dict[str, Any]) -> float:
    plan = step.get("plan") or {}
    if (env_id, plan.get("kind"), plan.get("name")) == SLOW_COORD:
        return SLOW_LATENCY_S
    return DEFAULT_STEP_LATENCY_S


class CrashController:
    """Deterministic crash injection for recovery tests/benchmarks.

    Two triggers are supported:

    * ``gap_coord`` -- crash in the receipt-commit gap for one specific
      coordinate (after the resource mutation committed, before the receipt
      transaction).  This creates exactly one in-doubt step.
    * ``after_receipts`` -- after N receipts have committed, crash at the
      next step's receipt gap.

    With ``hard_exit=True`` the process exits with code 77 immediately (the
    CLI benchmark path, faithful to a real process kill); otherwise
    :class:`SimulatedCrash` is raised for in-process tests.
    """

    def __init__(
        self,
        *,
        gap_coord: str | ResourceRef | None = None,
        after_receipts: int | None = None,
        hard_exit: bool = False,
        marker_path: str | Path | None = None,
        exit_code: int = 77,
    ):
        self.gap_coord = (
            ResourceRef.parse(gap_coord) if isinstance(gap_coord, str) else gap_coord
        )
        self.after_receipts = after_receipts
        self.hard_exit = hard_exit
        self.marker_path = Path(marker_path) if marker_path else None
        self.exit_code = exit_code
        self.committed = 0
        self.fired: dict[str, Any] | None = None

    def _is_gap_target(self, step: dict[str, Any], ref: ResourceRef) -> bool:
        if self.gap_coord is not None:
            return ref == self.gap_coord
        if self.after_receipts is not None:
            return self.committed >= self.after_receipts
        return False

    def before_receipt_commit(self, step: dict[str, Any], ref: ResourceRef,
                               executor: "Executor") -> None:
        if self.fired is not None:
            return
        if not self._is_gap_target(step, ref):
            return
        self.fired = {"point": "receipt-gap", "step_id": step["step_id"],
                      "coord": ref.coord(), "ts": now_ts(),
                      "committed_before": self.committed}
        marker = dict(self.fired)
        marker["state_dir"] = str(executor.layout.root) if executor.layout else None
        if self.marker_path is not None:
            try:
                atomic_write_json(self.marker_path, marker)
            except OSError:
                pass
        if self.hard_exit:
            os._exit(self.exit_code)
        raise SimulatedCrash("receipt-gap", step["step_id"])

    def after_receipt_committed(self, step: dict[str, Any]) -> None:
        self.committed += 1


class Executor:
    """Facade over ledger + resource store + receipt signing."""

    def __init__(
        self,
        ledger: Ledger,
        resources: ResourceStore,
        key: bytes,
        *,
        layout: StateLayout | None = None,
        crash: CrashController | None = None,
        latency: LatencyProfile | None = None,
        latency_scale: float = 1.0,
        sleeper: Callable[[float], None] = time.sleep,
        mutation_hook: MutationHook | None = None,
    ):
        self.ledger = ledger
        self.resources = resources
        self.key = key
        self.layout = layout
        self.crash = crash
        self.latency = latency or default_latency
        self.latency_scale = float(latency_scale)
        self.sleeper = sleeper
        self.mutation_hook = mutation_hook
        self.ingester = ReceiptIngester(
            ledger, resources, key=key,
            quarantine_dir=layout.quarantine_dir if layout else None,
        )
        self.backups = BackupService(
            ledger, resources, key,
            layout.backups_dir if layout else Path("backups"),
        )
        self.stats = {
            "receipts_committed": 0,
            "state_adopted": 0,
            "mutations": 0,
            "provider_calls": 0,
        }

    # -- setup --------------------------------------------------------------

    def register_builtin_envs(self) -> list[dict[str, Any]]:
        """Ensure the two known environments have persistent identities."""
        out = []
        for env_id, spec in ENVIRONMENTS.items():
            existing = self.ledger.get_environment(env_id)
            if existing is None:
                env_uuid = new_id("uuid")  # hex-ish prefixed? use real uuid below
                import uuid as _uuid

                env_uuid = str(_uuid.uuid4())
                fingerprint = f"envfp:{env_id}:{env_uuid[:12]}:shared-bundle-2026.11"
                row = self.ledger.register_environment(
                    env_id, env_uuid, spec["display_name"], fingerprint)
            else:
                row = existing
            out.append(row)
        self._write_identity_file(out)
        return out

    def _write_identity_file(self, envs: list[dict[str, Any]]) -> None:
        if self.layout is None:
            return
        payload = {
            "format": "delivery-executor-identity/1",
            "updated_at": now_ts(),
            "environments": [
                {
                    "env_id": e["env_id"],
                    "env_uuid": e["env_uuid"],
                    "display_name": e["display_name"],
                    "fingerprint": e["fingerprint"],
                    "created_at": e["created_at"],
                }
                for e in envs
            ],
        }
        atomic_write_json(self.layout.identity_file, payload)

    def require_env(self, env_id: str) -> dict[str, Any]:
        env = self.ledger.get_environment(env_id)
        if env is None:
            raise ExecutorError(
                f"environment {env_id!r} is not registered in this state directory")
        return env

    # -- deployment ----------------------------------------------------------

    def deploy(
        self,
        env_id: str,
        bundle: dict[str, Any] | None = None,
        *,
        bundle_dir: str | Path | None = None,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        env = self.require_env(env_id)
        bundle = bundle or load_bundle(bundle_dir)
        desired = render_bundle(bundle, env_id, env["env_uuid"])

        op_id = new_id("op")
        op = self.ledger.create_operation(
            op_id=op_id, env_id=env_id, env_uuid=env["env_uuid"], kind="deploy",
            bundle_id=bundle.get("bundle_id"), bundle_version=bundle.get("bundle_version"),
            idempotency_key=idempotency_key or f"deploy:{env_id}:{bundle.get('bundle_version')}:{new_id('k')}",
            params={"bundle_dir": bundle.get("_dir"),
                    "resources": [d["name"] for d in desired]},
        )
        for seq, d in enumerate(desired):
            self.ledger.add_step(
                step_id=new_id("step"), op_id=op_id, env_id=env_id,
                env_uuid=env["env_uuid"], seq=seq, action="apply",
                kind=d["kind"], target_name=d["name"],
                plan={
                    "kind": d["kind"], "name": d["name"], "content": d["content"],
                    "expected_sha": d["sha256"], "template_file": d["template_file"],
                },
            )
        self.ledger.update_operation_status(op_id, OP_RUNNING)
        return self.run_op(op_id)

    # -- rollback planning / execution --------------------------------------

    def plan_rollback(
        self, env_id: str, *, deploy_op_id: str | None = None
    ) -> dict[str, Any]:
        """Build an environment-scoped compensation operation for a deploy."""
        env = self.require_env(env_id)
        if deploy_op_id is None:
            deploys = [
                o for o in self.ledger.list_operations(env_id, status=OP_SUCCEEDED)
                if o["kind"] == "deploy"
            ]
            if not deploys:
                raise ExecutorError(f"no successful deploy found for environment {env_id!r}")
            deploy_op = max(deploys, key=lambda o: o["created_at"])
        else:
            deploy_op = self.ledger.get_operation(deploy_op_id)
            if deploy_op is None:
                raise UnknownOperationError(deploy_op_id)
            if deploy_op["env_id"] != env_id:
                raise EnvironmentScopeMismatch(
                    expected=env_id, actual=deploy_op["env_id"],
                    where=f"rollback plan for {env_id} referenced op {deploy_op_id}")

        deploy_steps = [s for s in self.ledger.list_steps(deploy_op["op_id"])
                        if s["status"] == "succeeded"]
        if not deploy_steps:
            raise ExecutorError(f"deploy op {deploy_op['op_id']} has no succeeded steps")

        # Reverse order compensation.  Each compensation action is derived from
        # the ACTUAL pre-image recorded by the resource event of the deploy
        # step (restore previous content) or a delete when there was none.
        specs: list[dict[str, Any]] = []
        for step in reversed(deploy_steps):
            plan = step["plan"]
            ref = ResourceRef(env_id, plan["kind"], plan["name"])
            ev = self._deploy_event_for_step(deploy_op["op_id"], step["step_id"], ref)
            if ev is not None and ev["before_content"] is not None and ev["before_sha256"]:
                action = "restore"
                content = ev["before_content"]
                expected_sha = ev["before_sha256"]
            else:
                action = "delete"
                content = None
                expected_sha = None
            specs.append({
                "compensates_step_id": step["step_id"],
                "action": action,
                "kind": plan["kind"],
                "name": plan["name"],
                "content": content,
                "expected_sha": expected_sha,
                "reason": f"compensate deploy step {step['step_id']} ({action})",
            })

        op_id = new_id("op")
        op = self.ledger.create_operation(
            op_id=op_id, env_id=env_id, env_uuid=env["env_uuid"], kind="rollback",
            parent_op_id=deploy_op["op_id"],
            params={"compensates_op": deploy_op["op_id"], "steps": len(specs)},
        )
        for seq, spec in enumerate(specs):
            self.ledger.add_step(
                step_id=new_id("step"), op_id=op_id, env_id=env_id,
                env_uuid=env["env_uuid"], seq=seq, action=spec["action"],
                kind=spec["kind"], target_name=spec["name"],
                plan={k: v for k, v in spec.items() if k != "compensates_step_id"},
                compensates_step_id=spec["compensates_step_id"],
            )
        return {"op": self.ledger.get_operation(op_id),
                "steps": self.ledger.list_steps(op_id)}

    def _deploy_event_for_step(self, op_id: str, step_id: str,
                               ref: ResourceRef) -> dict[str, Any] | None:
        events = self.resources.events_for_coordinate(ref)
        for ev in reversed(events):
            if ev["op_id"] == op_id and ev["step_id"] == step_id and \
                    ev["action"] in ("apply", "restore") and ev["changed"] == 1:
                return ev
        # Fallback: any event for that step (idempotent no-op deploy).
        for ev in reversed(events):
            if ev["op_id"] == op_id and ev["step_id"] == step_id:
                return ev
        return None

    def rollback(self, env_id: str, *, deploy_op_id: str | None = None) -> dict[str, Any]:
        plan = self.plan_rollback(env_id, deploy_op_id=deploy_op_id)
        op_id = plan["op"]["op_id"]
        self.ledger.update_operation_status(op_id, OP_RUNNING)
        return self.run_op(op_id)

    # -- restore from backup -------------------------------------------------

    def restore_backup(
        self,
        backup_path: str | Path,
        *,
        context_env: str | None = None,
        strict_context: bool = False,
    ) -> tuple[dict[str, Any], RestorePlan]:
        bundle = self.backups.load_verified(backup_path)
        bundle["_path"] = str(Path(backup_path))
        plan = self.backups.build_restore_plan(
            bundle, context_env=context_env, strict_context=strict_context)

        env = self.require_env(plan.origin_env_id)
        op_id = new_id("op")
        op = self.ledger.create_operation(
            op_id=op_id, env_id=plan.origin_env_id, env_uuid=plan.origin_env_uuid,
            kind="restore", backup_id=plan.backup_id,
            params={"backup_path": str(backup_path),
                    "context_env": context_env,
                    "context_warning": plan.context_warning,
                    "summary": plan.summary},
        )
        for seq, spec in enumerate(plan.steps):
            self.ledger.add_step(
                step_id=new_id("step"), op_id=op_id,
                env_id=plan.origin_env_id, env_uuid=plan.origin_env_uuid,
                seq=seq, action=spec.action, kind=spec.ref.kind,
                target_name=spec.ref.name, plan=spec.to_plan(),
            )
        self.ledger.add_event(
            "restore.plan", op_id=op_id, env_id=plan.origin_env_id,
            payload={"backup_id": plan.backup_id, "steps": len(plan.steps),
                     "context_warning": plan.context_warning})
        self.ledger.update_operation_status(op_id, OP_RUNNING)
        self.run_op(op_id)
        return self.ledger.get_operation(op_id), plan

    # -- step engine ---------------------------------------------------------

    def run_op(self, op_id: str) -> dict[str, Any]:
        """Execute all pending steps of an operation sequentially."""
        op = self.ledger.get_operation(op_id)
        if op is None:
            raise UnknownOperationError(op_id)
        self.ledger.update_operation_status(op_id, OP_RUNNING)
        for step in self.ledger.list_steps(op_id):
            if step["status"] in ("succeeded", "skipped"):
                continue
            self.execute_step(step["step_id"])
        return self.recompute_op(op_id)

    def recompute_op(self, op_id: str) -> dict[str, Any]:
        op = self.ledger.get_operation(op_id)
        if op is None:
            raise UnknownOperationError(op_id)
        steps = self.ledger.list_steps(op_id)
        if any(s["status"] == ST_FAILED for s in steps):
            status, error = OP_FAILED, "one or more steps failed"
            self.ledger.update_operation_status(op_id, status, error=error, finish=True)
        elif all(s["status"] == "succeeded" for s in steps):
            self.ledger.update_operation_status(op_id, OP_SUCCEEDED, finish=True)
        else:
            self.ledger.update_operation_status(op_id, OP_RUNNING)
        return self.ledger.get_operation(op_id)  # type: ignore[return-value]

    def execute_step(self, step_id: str) -> dict[str, Any]:
        """Execute one step with idempotent actual-state pre-check.

        Returns the persisted receipt as a dict.  Used directly by sequential
        runs and by queue workers (one queue job == one step).
        """
        step = self.ledger.get_step(step_id)
        if step is None:
            raise UnknownStepError(step_id)
        op = self.ledger.get_operation(step["op_id"])
        if op is None:
            raise UnknownOperationError(step["op_id"])
        # Defense in depth: the step's identity must equal the op's identity.
        if step["env_id"] != op["env_id"] or step["env_uuid"] != op["env_uuid"]:
            raise EnvironmentScopeMismatch(
                expected=f"{op['env_id']}/{op['env_uuid'][:8]}",
                actual=f"{step['env_id']}/{step['env_uuid'][:8]}",
                where=f"step {step_id}")

        if step["status"] == "succeeded":
            existing = self.ledger.successful_receipt_for_step(step_id)
            if existing:
                return dict(existing)

        attempt = self.ledger.mark_step_running(step_id)
        plan = step["plan"]
        ref = ResourceRef(step["env_id"], plan["kind"], plan["name"])
        action = step["action"]

        try:
            # -- reconciliation pre-check against ACTUAL resource state ------
            if action == "delete":
                if self.resources.is_absent(ref):
                    return self._adopt_from_state(
                        step, op, ref, action, attempt, after_sha=None,
                        reason="actual resource already absent")
            else:  # apply / restore
                content = plan.get("content") or ""
                expected_sha = plan.get("expected_sha") or sha256_text(content)
                if self.resources.is_present_with_sha(ref, expected_sha):
                    return self._adopt_from_state(
                        step, op, ref, action, attempt, after_sha=expected_sha,
                        reason="actual resource already matches desired sha")

            # -- simulated provider call latency + optional fault injection --
            delay = self.latency(step["env_id"], step) * self.latency_scale
            if delay > 0:
                self.sleeper(delay)
            self.stats["provider_calls"] += 1
            if self.mutation_hook is not None:
                self.mutation_hook(ref, action, attempt)

            receipt_id = new_id("rcpt")
            if action == "delete":
                result = self.resources.delete(
                    ref, op_id=op["op_id"], step_id=step_id, receipt_id=receipt_id)
                after_sha: str | None = None
            else:
                result = self.resources.apply(
                    ref, plan["content"], op_id=op["op_id"], step_id=step_id,
                    receipt_id=receipt_id, action=action)
                after_sha = result.after_sha256
            self.stats["mutations"] += 1 if result.changed else 0

            # -- crash window: effect durable in resource store, receipt not yet
            if self.crash is not None:
                self.crash.before_receipt_commit(step, ref, self)

            receipt = self.ingester.build_receipt(
                op=op, step=step, status=RCPT_SUCCEEDED, action=action,
                ref_dict=ref.to_dict(), attempt=attempt,
                before_sha256=result.before_sha256, after_sha256=after_sha,
                source="executor", receipt_id=receipt_id,
            )
            self.ledger.commit_step_receipt(step, receipt.to_dict())
            self.stats["receipts_committed"] += 1
            if self.crash is not None:
                self.crash.after_receipt_committed(step)
            return self.ledger.get_receipt(receipt_id)  # type: ignore[return-value]

        except SimulatedCrash:
            # Leave the step running / in-doubt for recovery; do not mark failed.
            raise
        except Exception as exc:
            self.ledger.mark_step_status(
                step_id, ST_FAILED, error=f"{type(exc).__name__}: {exc}")
            raise

    def _adopt_from_state(
        self, step: dict[str, Any], op: dict[str, Any], ref: ResourceRef,
        action: str, attempt: int, *, after_sha: str | None, reason: str,
    ) -> dict[str, Any]:
        """Close a step from actual resource evidence (recovery / idempotency)."""
        receipt_id = new_id("rcpt")
        post_state = "absent" if action == "delete" else "present"
        self.resources.adopt_reconciled(
            ref, op_id=op["op_id"], step_id=step["step_id"],
            receipt_id=receipt_id, post_state=post_state, after_sha=after_sha)
        receipt = self.ingester.build_receipt(
            op=op, step=step, status=RCPT_RECONCILED, action=action,
            ref_dict=ref.to_dict(), attempt=attempt,
            before_sha256=None, after_sha256=after_sha,
            source="resource-reconcile", receipt_id=receipt_id,
        )
        self.ledger.commit_step_receipt(step, receipt.to_dict())
        self.stats["receipts_committed"] += 1
        self.stats["state_adopted"] += 1
        return self.ledger.get_receipt(receipt_id)  # type: ignore[return-value]


# ---------------------------------------------------------------------------
# State opening / bootstrap
# ---------------------------------------------------------------------------


def open_executor(
    state_dir: str | Path,
    *,
    crash: CrashController | None = None,
    latency_scale: float = 1.0,
    sleeper: Callable[[float], None] = time.sleep,
    mutation_hook: MutationHook | None = None,
) -> Executor:
    layout = StateLayout(state_dir).ensure()
    key = load_or_create_key(layout.key_file)
    ledger = Ledger(layout.ledger_db)
    resources = ResourceStore(layout.resources_db)
    executor = Executor(
        ledger, resources, key, layout=layout, crash=crash,
        latency_scale=latency_scale, sleeper=sleeper, mutation_hook=mutation_hook,
    )
    return executor


def bootstrap(
    state_dir: str | Path,
    *,
    latency_scale: float = 1.0,
    sleeper: Callable[[float], None] = time.sleep,
    mutation_hook: MutationHook | None = None,
    crash: CrashController | None = None,
) -> Executor:
    """Create a fresh (or reopen existing) state dir and register both envs."""
    executor = open_executor(
        state_dir, crash=crash, latency_scale=latency_scale,
        sleeper=sleeper, mutation_hook=mutation_hook)
    executor.register_builtin_envs()
    return executor

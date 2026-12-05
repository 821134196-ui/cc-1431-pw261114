"""Environment-scoped backup bundles and restore planning.

A backup is a self-contained, integrity-protected JSON bundle that embeds the
**origin environment identity** (``env_id`` + persisted ``env_uuid``), the
template bundle version, a snapshot of every present resource in that
environment's namespace and the ledger position.

The restore planner never takes the target environment from the operator's
ambient context or from similar instance names: the compensation plan is
built by diffing the backup snapshot against the actual resource state of the
backup's *origin* environment only.  A context environment that disagrees is
either warned (default) or refused (``strict_context``); the plan scope is
the origin either way.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .ids import (
    atomic_write_json,
    new_id,
    now_ts,
    sha256_json,
    sign_fields,
    verify_signature,
)
from .ledger import Ledger
from .model import ResourceRef
from .resources import ResourceStore

BACKUP_FORMAT = "delivery-executor-backup/1"


@dataclass
class RestoreStepSpec:
    seq: int
    action: str  # "restore" (put backed-up content) | "delete" (remove post-backup extra)
    ref: ResourceRef
    content: str | None
    expected_sha: str | None
    reason: str

    def to_plan(self) -> dict[str, Any]:
        return {
            "kind": self.ref.kind,
            "name": self.ref.name,
            "content": self.content,
            "expected_sha": self.expected_sha,
            "reason": self.reason,
            "backup_seq": self.seq,
        }


@dataclass
class RestorePlan:
    bundle_path: Path
    backup_id: str
    origin_env_id: str
    origin_env_uuid: str
    context_env: str | None
    context_warning: str | None
    strict_context: bool
    steps: list[RestoreStepSpec] = field(default_factory=list)
    unchanged: list[str] = field(default_factory=list)
    summary: dict[str, Any] = field(default_factory=dict)

    @property
    def scope_env_id(self) -> str:
        return self.origin_env_id


class BackupService:
    def __init__(self, ledger: Ledger, resources: ResourceStore, key: bytes,
                 backups_dir: str | Path):
        self.ledger = ledger
        self.resources = resources
        self.key = key
        self.backups_dir = Path(backups_dir)
        self.backups_dir.mkdir(parents=True, exist_ok=True)

    # -- creation -----------------------------------------------------------

    def create_backup(
        self, env_id: str, *, note: str | None = None, out_path: str | Path | None = None
    ) -> tuple[Path, dict[str, Any]]:
        env = self.ledger.get_environment(env_id)
        if env is None:
            raise KeyError(f"environment {env_id!r} not registered; run init first")

        snapshot = self.resources.snapshot_env(env_id)
        deploys = [
            o for o in self.ledger.list_operations(env_id, status="succeeded")
            if o["kind"] == "deploy"
        ]
        source_deploy = max(deploys, key=lambda o: o["created_at"]) if deploys else None

        backup_id = new_id("bak")
        bundle: dict[str, Any] = {
            "format": BACKUP_FORMAT,
            "backup_id": backup_id,
            "created_at": now_ts(),
            "created_at_display": datetime.now(timezone.utc).isoformat(),
            "kind": "env-config-backup",
            "note": note or "",
            "origin": {
                "env_id": env["env_id"],
                "env_uuid": env["env_uuid"],
                "display_name": env["display_name"],
                "fingerprint": env["fingerprint"],
            },
            "template_bundle": {
                "bundle_id": source_deploy["bundle_id"] if source_deploy else None,
                "bundle_version": source_deploy["bundle_version"] if source_deploy else None,
                "source_deploy_op_id": source_deploy["op_id"] if source_deploy else None,
            },
            "ledger_event_seq": self.ledger.last_event_seq(),
            "resources": snapshot,
        }
        checksum = sha256_json(bundle)
        bundle["checksum_sha256"] = checksum
        bundle["signature"] = sign_fields(self.key, [checksum, BACKUP_FORMAT, backup_id])

        if out_path is None:
            stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
            out_path = self.backups_dir / f"backup-{env_id}-{stamp}-{backup_id[-8:]}.json"
        out_path = Path(out_path)
        atomic_write_json(out_path, bundle)

        self.ledger.add_backup_record(
            backup_id=backup_id, path=str(out_path),
            origin_env_id=env_id, origin_env_uuid=env["env_uuid"],
            manifest_sha256=checksum, note=note,
            summary={"resources": len(snapshot),
                     "source_deploy_op_id": source_deploy["op_id"] if source_deploy else None},
        )
        return out_path, bundle

    # -- loading / verification ---------------------------------------------

    def load_verified(self, path: str | Path) -> dict[str, Any]:
        path = Path(path)
        bundle = json.loads(path.read_text(encoding="utf-8"))
        required = ("format", "backup_id", "origin", "resources", "checksum_sha256",
                    "signature")
        missing = [k for k in required if k not in bundle]
        if missing:
            from .errors import BackupIntegrityError

            raise BackupIntegrityError(f"backup {path} missing fields: {missing}")
        core = {k: v for k, v in bundle.items()
                if k not in ("checksum_sha256", "signature")}
        actual = sha256_json(core)
        if actual != bundle["checksum_sha256"]:
            from .errors import BackupIntegrityError

            raise BackupIntegrityError(
                f"backup checksum mismatch for {path}: file may be corrupted or tampered")
        if not verify_signature(
            self.key,
            [bundle["checksum_sha256"], bundle["format"], bundle["backup_id"]],
            bundle["signature"],
        ):
            from .errors import BackupIntegrityError

            raise BackupIntegrityError(f"backup signature invalid for {path}")
        return bundle

    # -- planning ------------------------------------------------------------

    def build_restore_plan(
        self,
        bundle: dict[str, Any],
        *,
        context_env: str | None = None,
        strict_context: bool = False,
    ) -> RestorePlan:
        from .errors import EnvironmentScopeMismatch, IdentityError

        origin = bundle["origin"]["env_id"]
        origin_uuid = bundle["origin"]["env_uuid"]

        registered = self.ledger.get_environment(origin)
        if registered is None:
            raise IdentityError(
                f"backup origin environment {origin!r} is not registered in this state; "
                "refusing to restore into an unknown identity")
        if registered["env_uuid"] != origin_uuid:
            raise IdentityError(
                f"backup origin uuid {origin_uuid} does not match registered "
                f"{origin!r} uuid {registered['env_uuid']}; this backup belongs to a "
                "different environment identity")

        warning = None
        if context_env is not None and context_env != origin:
            warning = (
                f"caller context environment is {context_env!r} but backup belongs to "
                f"{origin!r}; compensation is scoped to the backup origin only"
            )
            if strict_context:
                raise EnvironmentScopeMismatch(
                    expected=origin, actual=context_env,
                    where="restore --context-env (strict)")

        current = {
            (c["kind"], c["name"]): c
            for c in self.resources.list_coordinates(origin)
        }
        backup_map = {(r["kind"], r["name"]): r for r in bundle["resources"]}

        steps: list[RestoreStepSpec] = []
        unchanged: list[str] = []
        seq = 0

        # 1) Bring backed-up resources back to their snapshot content.
        for r in bundle["resources"]:
            ref = ResourceRef(origin, r["kind"], r["name"])
            cur = current.get((r["kind"], r["name"]))
            if cur is not None and cur["state"] == "present" and \
                    cur["content_sha256"] == r["sha256"]:
                unchanged.append(ref.coord())
                continue
            reason = ("missing in actual state" if cur is None
                      else f"actual sha {cur['content_sha256'][:12]} != backup "
                           f"{r['sha256'][:12]}")
            steps.append(RestoreStepSpec(
                seq=seq, action="restore", ref=ref,
                content=r["content"], expected_sha=r["sha256"], reason=reason,
            ))
            seq += 1

        # 2) Remove resources that exist now but were not in the old backup
        #    (changes made after the backup -- the compensation tail).
        for key, cur in current.items():
            if key in backup_map:
                continue
            if cur["state"] != "present":
                continue
            ref = ResourceRef(origin, key[0], key[1])
            steps.append(RestoreStepSpec(
                seq=seq, action="delete", ref=ref, content=None, expected_sha=None,
                reason="resource created after the backup; absent from backup snapshot",
            ))
            seq += 1

        return RestorePlan(
            bundle_path=Path(bundle.get("_path", "")),
            backup_id=bundle["backup_id"],
            origin_env_id=origin,
            origin_env_uuid=origin_uuid,
            context_env=context_env,
            context_warning=warning,
            strict_context=strict_context,
            steps=steps,
            unchanged=unchanged,
            summary={
                "backup_resources": len(bundle["resources"]),
                "restore_steps": sum(1 for s in steps if s.action == "restore"),
                "delete_steps": sum(1 for s in steps if s.action == "delete"),
                "unchanged": len(unchanged),
            },
        )

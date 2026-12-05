"""Core domain objects and the two-environment topology.

The whole safety model rests on one rule: every mutable thing (operation,
step, receipt, queue job, backup, resource event) carries the persistent
``env_id`` *and* ``env_uuid`` of the environment it belongs to.  Instance
names are deliberately similar across environments because the template
bundle is shared; routing is never done by name similarity alone.
"""

from __future__ import annotations

from dataclasses import dataclass, field, asdict
from typing import Any

# ---------------------------------------------------------------------------
# Environments
# ---------------------------------------------------------------------------

#: The two environments in scope.  ``env_id`` is the stable machine key used
#: everywhere; ``env_uuid`` is generated once per state directory and stored
#: in the ledger + identity file, so a backup/receipt can be bound to the
#: exact environment identity it was produced by.
ENVIRONMENTS: dict[str, dict[str, str]] = {
    "test": {
        "env_id": "test",
        "display_name": "测试环境",
        "env_short": "t",
        "namespace": "test",
        "replicas": "1",
        "domain": "test.internal.example.local",
    },
    "staging": {
        "env_id": "staging",
        "display_name": "预发环境",
        "env_short": "stg",
        "namespace": "staging",
        "replicas": "2",
        "domain": "staging.internal.example.local",
    },
}

ENV_IDS: tuple[str, ...] = ("test", "staging")


def env_spec(env_id: str) -> dict[str, str]:
    try:
        return ENVIRONMENTS[env_id]
    except KeyError as exc:  # pragma: no cover - defensive
        raise KeyError(f"unknown environment {env_id!r}; known: {ENV_IDS}") from exc


# ---------------------------------------------------------------------------
# Resource coordinates
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ResourceRef:
    """A resource in the simulated config plane.

    ``(env_id, kind, name)`` is the globally unique coordinate.  The same
    ``name`` (e.g. ``edge-gateway``) exists in both environments' namespaces
    because they share the template bundle -- that is exactly the collision
    the scope guards exist for.
    """

    env_id: str
    kind: str
    name: str

    def key(self) -> tuple[str, str, str]:
        return (self.env_id, self.kind, self.name)

    def coord(self) -> str:
        return f"{self.env_id}/{self.kind}/{self.name}"

    @classmethod
    def parse(cls, text: str) -> "ResourceRef":
        parts = text.split("/")
        if len(parts) != 3:
            raise ValueError(f"expected ENV/KIND/NAME coordinate, got {text!r}")
        return cls(env_id=parts[0], kind=parts[1], name="/".join(parts[2:]))

    def to_dict(self) -> dict[str, str]:
        return {"env_id": self.env_id, "kind": self.kind, "name": self.name}


# ---------------------------------------------------------------------------
# Receipt
# ---------------------------------------------------------------------------

#: Receipt statuses
RCPT_SUCCEEDED = "succeeded"
RCPT_FAILED = "failed"
RCPT_RECONCILED = "reconciled"  # effect verified from actual resource state

#: Step / operation statuses
ST_PENDING = "pending"
ST_RUNNING = "running"
ST_SUCCEEDED = "succeeded"
ST_FAILED = "failed"
ST_SKIPPED = "skipped"

OP_CREATED = "created"
OP_RUNNING = "running"
OP_SUCCEEDED = "succeeded"
OP_FAILED = "failed"
OP_CRASHED = "crashed"  # left mid-flight by a simulated/real crash


@dataclass
class Receipt:
    """Per-step acknowledgement, persisted durably with environment identity."""

    receipt_id: str
    env_id: str
    env_uuid: str
    op_id: str
    step_id: str
    seq: int
    status: str
    action: str
    resource: dict[str, str]
    attempt: int
    produced_at: float
    source: str = "executor"  # executor | inbox | reconcile
    before_sha256: str | None = None
    after_sha256: str | None = None
    envelope_id: str | None = None
    signature: str = ""

    def signing_fields(self) -> list[Any]:
        r = self.resource
        return [
            self.receipt_id,
            self.env_id,
            self.env_uuid,
            self.op_id,
            self.step_id,
            self.seq,
            self.status,
            self.action,
            r.get("env_id"),
            r.get("kind"),
            r.get("name"),
            self.before_sha256 or "",
            self.after_sha256 or "",
            self.attempt,
            round(self.produced_at, 6),
            self.source,
        ]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "Receipt":
        return cls(
            receipt_id=d["receipt_id"],
            env_id=d["env_id"],
            env_uuid=d["env_uuid"],
            op_id=d["op_id"],
            step_id=d["step_id"],
            seq=d["seq"],
            status=d["status"],
            action=d["action"],
            resource=dict(d["resource"]),
            attempt=d.get("attempt", 1),
            produced_at=d["produced_at"],
            source=d.get("source", "executor"),
            before_sha256=d.get("before_sha256"),
            after_sha256=d.get("after_sha256"),
            envelope_id=d.get("envelope_id"),
            signature=d.get("signature", ""),
        )


@dataclass
class IngestResult:
    accepted: bool
    reason: str
    receipt_id: str | None = None
    posted_env_id: str | None = None
    duplicate: bool = False
    detail: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class ScopeCheck:
    name: str
    ok: bool
    detail: str = ""

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass
class ScopeReport:
    ok: bool
    checks: list[ScopeCheck] = field(default_factory=list)
    violations: list[dict[str, Any]] = field(default_factory=list)
    per_env: dict[str, Any] = field(default_factory=dict)
    touched: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "checks": [c.to_dict() for c in self.checks],
            "violations": self.violations,
            "per_env": self.per_env,
            "touched": self.touched,
        }

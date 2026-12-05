"""The simulated *actual* resource plane.

This is deliberately a separate SQLite database from the executor ledger:
the ledger records what the executor *believes* happened (receipts), while
the resource store records the state of the external config plane after each
mutation.  Scope verification for the task is done by reading THIS store and
cross-checking it against the ledger -- never by trusting receipt claims.

Coordinates are always ``(env_id, kind, name)``.  The same ``name`` exists in
both environments (shared template bundle); the ``env_id`` namespace is the
only thing separating ``test/.../edge-gateway`` from ``staging/.../edge-gateway``.
"""

from __future__ import annotations

import sqlite3
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .ids import new_id, now_ts, sha256_text
from .model import ResourceRef, ScopeCheck, ScopeReport

SCHEMA = """
CREATE TABLE IF NOT EXISTS resources (
    env_id           TEXT NOT NULL,
    kind             TEXT NOT NULL,
    name             TEXT NOT NULL,
    content          TEXT NOT NULL,
    content_sha256    TEXT NOT NULL,
    version          INTEGER NOT NULL DEFAULT 1,
    state            TEXT NOT NULL DEFAULT 'present',  -- present | absent
    applied_by_op    TEXT,
    applied_by_step  TEXT,
    receipt_id       TEXT,
    updated_at       REAL NOT NULL,
    PRIMARY KEY (env_id, kind, name)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS resource_events (
    event_id         TEXT PRIMARY KEY,
    ts               REAL NOT NULL,
    env_id           TEXT NOT NULL,
    kind             TEXT NOT NULL,
    name             TEXT NOT NULL,
    action           TEXT NOT NULL,   -- apply | delete | restore | reconcile-adopt
    changed          INTEGER NOT NULL,
    op_id            TEXT,
    step_id          TEXT,
    receipt_id       TEXT,
    version          INTEGER,
    before_sha256    TEXT,
    after_sha256     TEXT,
    before_content   TEXT,
    after_content    TEXT
);
CREATE INDEX IF NOT EXISTS idx_revents_coord
    ON resource_events(env_id, kind, name, ts);
CREATE INDEX IF NOT EXISTS idx_revents_op ON resource_events(op_id);
"""


@dataclass
class MutationResult:
    ref: ResourceRef
    action: str
    changed: bool
    version: int
    before_sha256: str | None
    after_sha256: str | None
    before_content: str | None
    after_content: str | None


class ResourceStore:
    """Durable mirror of the real config resources the executor manages."""

    def __init__(self, db_path: str | Path):
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self.conn = sqlite3.connect(
            str(self.db_path), check_same_thread=False, isolation_level=None
        )
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=FULL")
        self.conn.execute("PRAGMA busy_timeout=5000")
        with self._lock:
            self.conn.executescript(SCHEMA)

    def close(self) -> None:
        with self._lock:
            self.conn.close()

    # -- reads -------------------------------------------------------------

    def get_row(self, ref: ResourceRef) -> dict[str, Any] | None:
        with self._lock:
            row = self.conn.execute(
                "SELECT * FROM resources WHERE env_id=? AND kind=? AND name=?",
                ref.key(),
            ).fetchone()
            return dict(row) if row else None

    def get_content(self, ref: ResourceRef) -> str | None:
        row = self.get_row(ref)
        if row and row["state"] == "present":
            return row["content"]
        return None

    def is_present_with_sha(self, ref: ResourceRef, sha: str) -> bool:
        row = self.get_row(ref)
        return bool(row and row["state"] == "present" and row["content_sha256"] == sha)

    def is_absent(self, ref: ResourceRef) -> bool:
        row = self.get_row(ref)
        return row is None or row["state"] == "absent"

    def list_coordinates(self, env_id: str) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT * FROM resources WHERE env_id=? ORDER BY kind, name", (env_id,)
            ).fetchall()
            return [dict(r) for r in rows]

    def snapshot_env(self, env_id: str) -> list[dict[str, Any]]:
        """Current PRESENT resources of one env (backup source)."""
        return [
            {
                "kind": r["kind"],
                "name": r["name"],
                "content": r["content"],
                "sha256": r["content_sha256"],
                "version": r["version"],
            }
            for r in self.list_coordinates(env_id)
            if r["state"] == "present"
        ]

    def events_for_coordinate(self, ref: ResourceRef) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT * FROM resource_events WHERE env_id=? AND kind=? AND name=? "
                "ORDER BY ts, rowid",
                ref.key(),
            ).fetchall()
            return [dict(r) for r in rows]

    def event_for_receipt(self, receipt_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self.conn.execute(
                "SELECT * FROM resource_events WHERE receipt_id=? ORDER BY ts DESC LIMIT 1",
                (receipt_id,),
            ).fetchone()
            return dict(row) if row else None

    def events_for_op(self, op_id: str) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT * FROM resource_events WHERE op_id=? ORDER BY ts, rowid", (op_id,)
            ).fetchall()
            return [dict(r) for r in rows]

    def all_events(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self.conn.execute(
                "SELECT * FROM resource_events ORDER BY ts, rowid").fetchall()
            return [dict(r) for r in rows]

    # -- mutations ----------------------------------------------------------

    def _record_event(
        self, *, ref: ResourceRef, action: str, changed: bool, op_id: str | None,
        step_id: str | None, receipt_id: str | None, version: int,
        before_sha: str | None, after_sha: str | None,
        before_content: str | None, after_content: str | None,
    ) -> None:
        self.conn.execute(
            "INSERT INTO resource_events(event_id, ts, env_id, kind, name, action, "
            "changed, op_id, step_id, receipt_id, version, before_sha256, after_sha256, "
            "before_content, after_content) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (new_id("rev"), now_ts(), ref.env_id, ref.kind, ref.name, action,
             1 if changed else 0, op_id, step_id, receipt_id, version, before_sha,
             after_sha, before_content, after_content),
        )

    def apply(
        self,
        ref: ResourceRef,
        content: str,
        *,
        op_id: str | None = None,
        step_id: str | None = None,
        receipt_id: str | None = None,
        action: str = "apply",
    ) -> MutationResult:
        """Put ``content`` at the coordinate (idempotent: same sha => no change)."""
        after_sha = sha256_text(content)
        with self._lock:
            try:
                self.conn.execute("BEGIN IMMEDIATE")
                row = self.conn.execute(
                    "SELECT * FROM resources WHERE env_id=? AND kind=? AND name=?",
                    ref.key(),
                ).fetchone()
                before_sha = row["content_sha256"] if row else None
                before_content = row["content"] if row else None

                if row is not None and row["state"] == "present" and row["content_sha256"] == after_sha:
                    self._record_event(
                        ref=ref, action=action, changed=False, op_id=op_id,
                        step_id=step_id, receipt_id=receipt_id, version=row["version"],
                        before_sha=before_sha, after_sha=after_sha,
                        before_content=before_content, after_content=content,
                    )
                    self.conn.execute("COMMIT")
                    return MutationResult(ref, action, False, row["version"],
                                         before_sha, after_sha, before_content, content)

                version = (row["version"] + 1) if row else 1
                self.conn.execute(
                    "INSERT INTO resources(env_id, kind, name, content, content_sha256, "
                    "version, state, applied_by_op, applied_by_step, receipt_id, updated_at) "
                    "VALUES (?,?,?,?,?,?, 'present', ?, ?, ?, ?) "
                    "ON CONFLICT(env_id, kind, name) DO UPDATE SET content=excluded.content, "
                    "content_sha256=excluded.content_sha256, version=excluded.version, "
                    "state='present', applied_by_op=excluded.applied_by_op, "
                    "applied_by_step=excluded.applied_by_step, receipt_id=excluded.receipt_id, "
                    "updated_at=excluded.updated_at",
                    (ref.env_id, ref.kind, ref.name, content, after_sha, version,
                     op_id, step_id, receipt_id, now_ts()),
                )
                self._record_event(
                    ref=ref, action=action, changed=True, op_id=op_id,
                    step_id=step_id, receipt_id=receipt_id, version=version,
                    before_sha=before_sha, after_sha=after_sha,
                    before_content=before_content, after_content=content,
                )
                self.conn.execute("COMMIT")
                return MutationResult(ref, action, True, version, before_sha, after_sha,
                                      before_content, content)
            except Exception:
                self.conn.execute("ROLLBACK")
                raise

    def delete(
        self,
        ref: ResourceRef,
        *,
        op_id: str | None = None,
        step_id: str | None = None,
        receipt_id: str | None = None,
        action: str = "delete",
    ) -> MutationResult:
        """Remove the coordinate's live configuration (idempotent)."""
        with self._lock:
            try:
                self.conn.execute("BEGIN IMMEDIATE")
                row = self.conn.execute(
                    "SELECT * FROM resources WHERE env_id=? AND kind=? AND name=?",
                    ref.key(),
                ).fetchone()
                if row is None or row["state"] == "absent":
                    self._record_event(
                        ref=ref, action=action, changed=False, op_id=op_id,
                        step_id=step_id, receipt_id=receipt_id,
                        version=row["version"] if row else 0,
                        before_sha=row["content_sha256"] if row else None,
                        after_sha=None,
                        before_content=row["content"] if row else None,
                        after_content=None,
                    )
                    self.conn.execute("COMMIT")
                    return MutationResult(
                        ref, action, False, row["version"] if row else 0,
                        row["content_sha256"] if row else None, None,
                        row["content"] if row else None, None,
                    )
                before_sha = row["content_sha256"]
                before_content = row["content"]
                self.conn.execute(
                    "UPDATE resources SET state='absent', applied_by_op=?, "
                    "applied_by_step=?, receipt_id=?, updated_at=? "
                    "WHERE env_id=? AND kind=? AND name=?",
                    (op_id, step_id, receipt_id, now_ts(), *ref.key()),
                )
                self._record_event(
                    ref=ref, action=action, changed=True, op_id=op_id,
                    step_id=step_id, receipt_id=receipt_id, version=row["version"],
                    before_sha=before_sha, after_sha=None,
                    before_content=before_content, after_content=None,
                )
                self.conn.execute("COMMIT")
                return MutationResult(ref, action, True, row["version"], before_sha, None,
                                      before_content, None)
            except Exception:
                self.conn.execute("ROLLBACK")
                raise

    def adopt_reconciled(
        self, ref: ResourceRef, *, op_id: str, step_id: str, receipt_id: str,
        post_state: str, after_sha: str | None,
    ) -> None:
        """Record that recovery verified an already-effective resource state."""
        with self._lock:
            row = self.conn.execute(
                "SELECT * FROM resources WHERE env_id=? AND kind=? AND name=?",
                ref.key(),
            ).fetchone()
            self._record_event(
                ref=ref, action="reconcile-adopt", changed=False, op_id=op_id,
                step_id=step_id, receipt_id=receipt_id,
                version=row["version"] if row else 0,
                before_sha=row["content_sha256"] if row else None,
                after_sha=after_sha,
                before_content=row["content"] if row else None,
                after_content=(row["content"] if row and post_state == "present" else None),
            )

    # -- independent scope audit --------------------------------------------

    def audit_against_ledger(self, ledger) -> ScopeReport:
        """Cross-check actual resource state against ledger identity/receipts.

        ``ledger`` is a :class:`~delivery_executor.ledger.Ledger`.  This method
        only reads both stores; it is the independent "verify scope from real
        resource state" step.
        """
        checks: list[ScopeCheck] = []
        violations: list[dict[str, Any]] = []

        ops = {op["op_id"]: op for op in ledger.list_operations()}
        envs = {e["env_id"]: e for e in ledger.list_environments()}

        def add(name: str, ok: bool, detail: str = "") -> None:
            checks.append(ScopeCheck(name, ok, detail))
            if not ok:
                violations.append({"check": name, "detail": detail})

        # 1. Every resource row's last-writer op must belong to the same env.
        with self._lock:
            rows = self.conn.execute("SELECT * FROM resources").fetchall()
        for r in rows:
            row = dict(r)
            op_id = row["applied_by_op"]
            if op_id and op_id in ops:
                op_env = ops[op_id]["env_id"]
                if op_env != row["env_id"]:
                    add(
                        "resource-row-scope",
                        False,
                        f"resource {row['env_id']}/{row['kind']}/{row['name']} "
                        f"last written by op {op_id} bound to env {op_env!r}",
                    )
            # unknown op is not itself a scope violation (e.g. seed outside ledger)

        # 2. Every resource event's op must be bound to the event's env.
        cross_events = 0
        for ev in self.all_events():
            op_id = ev["op_id"]
            if op_id and op_id in ops:
                op_env = ops[op_id]["env_id"]
                if op_env != ev["env_id"]:
                    cross_events += 1
                    violations.append({
                        "check": "resource-event-scope",
                        "detail": f"event {ev['event_id']} on {ev['env_id']}/"
                                  f"{ev['kind']}/{ev['name']} from op {op_id} "
                                  f"bound to {op_env!r}",
                    })
        add("resource-event-scope", cross_events == 0,
            f"{cross_events} cross-env resource events")

        # 3a. The LATEST successful/reconciled receipt per coordinate must
        #     converge with the CURRENT actual resource state.  Older receipts
        #     are history: a later restore/rollback legitimately supersedes
        #     their post-condition, so they are checked per-event in 3b.
        receipts = ledger.list_receipts()
        latest_by_coord: dict[tuple[str, str, str], dict[str, Any]] = {}
        for rc in receipts:
            if rc["status"] not in ("succeeded", "reconciled"):
                continue
            key = (rc["resource_env"], rc["resource_kind"], rc["resource_name"])
            latest_by_coord[key] = rc  # ordered by received_at, rowid -> last wins
        drift = 0
        for key, rc in latest_by_coord.items():
            ref = ResourceRef(*key)
            if rc["action"] == "delete":
                ok = self.is_absent(ref)
                want = "absent"
            else:
                row = self.get_row(ref)
                ok = bool(row and row["state"] == "present"
                          and row["content_sha256"] == rc["after_sha256"])
                want = f"present sha={str(rc['after_sha256'])[:12]}"
            if not ok:
                drift += 1
                violations.append({
                    "check": "latest-receipt-state-convergence",
                    "detail": f"latest receipt {rc['receipt_id']} for {ref.coord()} "
                              f"({rc['env_id']}) claims {rc['action']} -> {want}, "
                              f"actual state disagrees",
                })
        add("latest-receipt-state-convergence", drift == 0,
            f"{len(latest_by_coord)} coordinates with terminal receipts, {drift} drift")

        # 3b. Every receipt that has a matching resource event must agree with
        #     that event's recorded mutation result (cross-store correspondence,
        #     independent of later state changes).
        mismatch = 0
        checked_pairs = 0
        for rc in receipts:
            if rc["status"] not in ("succeeded", "reconciled"):
                continue
            ev = self.event_for_receipt(rc["receipt_id"])
            if ev is None:
                continue  # externally delivered receipt, no local mutation event
            checked_pairs += 1
            # A recovery/adoption receipt is paired with a ``reconcile-adopt``
            # event: the resource state already satisfied the receipt's
            # post-condition, so no mutation was recorded.  The receipt's own
            # action (delete/apply/restore) names the intended compensation.
            adopt_pair = (rc["status"] == "reconciled"
                          and ev["action"] == "reconcile-adopt")
            if rc["action"] == "delete":
                allowed_event_actions = ("delete", "reconcile-adopt") \
                    if adopt_pair else ("delete",)
                if ev["after_sha256"] is not None or \
                        ev["action"] not in allowed_event_actions:
                    mismatch += 1
                    violations.append({
                        "check": "receipt-event-correspondence",
                        "detail": f"delete receipt {rc['receipt_id']} disagrees with "
                                  f"event {ev['event_id']} action={ev['action']} "
                                  f"after_sha={ev['after_sha256']}",
                    })
            else:
                if ev["after_sha256"] != rc["after_sha256"]:
                    mismatch += 1
                    violations.append({
                        "check": "receipt-event-correspondence",
                        "detail": f"apply/restore receipt {rc['receipt_id']} "
                                  f"after_sha={str(rc['after_sha256'])[:12]} vs event "
                                  f"{ev['event_id']} after_sha={str(ev['after_sha256'])[:12]}",
                    })
        add("receipt-event-correspondence", mismatch == 0,
            f"{checked_pairs} receipt<->event pairs checked, {mismatch} mismatch")

        # 4. Receipt identity must match its operation identity (no cross-ledger post).
        id_mismatch = 0
        for rc in receipts:
            op = ops.get(rc["op_id"])
            if op is None:
                continue
            if rc["env_id"] != op["env_id"] or rc["env_uuid"] != op["env_uuid"]:
                id_mismatch += 1
                violations.append({
                    "check": "receipt-identity-binding",
                    "detail": f"receipt {rc['receipt_id']} identity "
                              f"{rc['env_id']}/{rc['env_uuid'][:8]} != op "
                              f"{op['env_id']}/{op['env_uuid'][:8]}",
                })
        add("receipt-identity-binding", id_mismatch == 0,
            f"{id_mismatch} identity mismatches among {len(receipts)} receipts")

        # 5. Per-environment summary + touched coordinates per operation.
        per_env: dict[str, Any] = {}
        touched: list[dict[str, Any]] = []
        for env_id in sorted(envs):
            coords = self.list_coordinates(env_id)
            per_env[env_id] = {
                "registered": True,
                "present": sum(1 for c in coords if c["state"] == "present"),
                "absent": sum(1 for c in coords if c["state"] == "absent"),
                "coordinates": [
                    {
                        "coord": f"{c['env_id']}/{c['kind']}/{c['name']}",
                        "state": c["state"],
                        "sha256": c["content_sha256"],
                        "version": c["version"],
                        "last_op": c["applied_by_op"],
                    }
                    for c in coords
                ],
            }
        for op_id, op in ops.items():
            evs = self.events_for_op(op_id)
            coords = sorted({f"{e['env_id']}/{e['kind']}/{e['name']}" for e in evs})
            actions = {}
            for e in evs:
                actions[e["action"]] = actions.get(e["action"], 0) + 1
            touched.append({
                "op_id": op_id,
                "env_id": op["env_id"],
                "kind": op["kind"],
                "status": op["status"],
                "events": len(evs),
                "actions": actions,
                "coordinates": coords,
                "scope_ok": all(c.startswith(op["env_id"] + "/") for c in coords),
            })
        add("operation-scope-all-own-env",
            all(t["scope_ok"] for t in touched),
            f"{sum(1 for t in touched if not t['scope_ok'])} ops touched foreign coordinates")

        return ScopeReport(
            ok=not violations,
            checks=checks,
            violations=violations,
            per_env=per_env,
            touched=touched,
        )

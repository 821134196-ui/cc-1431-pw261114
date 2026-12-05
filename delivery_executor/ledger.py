"""Durable ledger: environment identity, operations, steps, receipts,
events, backup records, receipt inbox and the durable queue tables.

SQLite is opened in WAL mode with ``synchronous=FULL``; every state
transition is committed in its own transaction so that a process crash at any
point leaves a recoverable, internally consistent-ish state (a step may be left
``running`` with no receipt -- that is the in-doubt window recovery resolves
against the actual resource store).

A single connection guarded by a re-entrant lock is used: the executor runs
worker threads, and all access is serialized at the Python level while SQLite
handles the on-disk durability.
"""

from __future__ import annotations

import json
import sqlite3
import threading
from pathlib import Path
from typing import Any, Iterable

from .ids import new_id, now_ts
from .model import (
    OP_CREATED,
    OP_RUNNING,
    ST_PENDING,
    ST_RUNNING,
)

SCHEMA = """
CREATE TABLE IF NOT EXISTS environments (
    env_id              TEXT PRIMARY KEY,
    env_uuid            TEXT NOT NULL UNIQUE,
    name                TEXT NOT NULL,
    display_name        TEXT NOT NULL,
    fingerprint         TEXT NOT NULL,
    created_at          REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS operations (
    op_id               TEXT PRIMARY KEY,
    env_id              TEXT NOT NULL,
    env_uuid            TEXT NOT NULL,
    kind                TEXT NOT NULL,
    status              TEXT NOT NULL,
    bundle_id           TEXT,
    bundle_version      TEXT,
    parent_op_id        TEXT,
    backup_id           TEXT,
    idempotency_key     TEXT UNIQUE,
    params_json         TEXT NOT NULL DEFAULT '{}',
    error               TEXT,
    created_at          REAL NOT NULL,
    started_at          REAL,
    finished_at         REAL
);
CREATE INDEX IF NOT EXISTS idx_ops_env ON operations(env_id, created_at);
CREATE INDEX IF NOT EXISTS idx_ops_status ON operations(status);

CREATE TABLE IF NOT EXISTS steps (
    step_id             TEXT PRIMARY KEY,
    op_id               TEXT NOT NULL,
    env_id              TEXT NOT NULL,
    env_uuid            TEXT NOT NULL,
    seq                 INTEGER NOT NULL,
    action              TEXT NOT NULL,
    kind                TEXT NOT NULL,
    target_name         TEXT NOT NULL,
    plan_json           TEXT NOT NULL,
    status              TEXT NOT NULL,
    attempts            INTEGER NOT NULL DEFAULT 0,
    error               TEXT,
    compensates_step_id TEXT,
    created_at          REAL NOT NULL,
    updated_at          REAL NOT NULL,
    UNIQUE(op_id, seq)
);
CREATE INDEX IF NOT EXISTS idx_steps_op ON steps(op_id, seq);
CREATE INDEX IF NOT EXISTS idx_steps_status ON steps(status);

CREATE TABLE IF NOT EXISTS receipts (
    receipt_id          TEXT PRIMARY KEY,
    envelope_id         TEXT,
    op_id               TEXT NOT NULL,
    step_id             TEXT NOT NULL,
    env_id              TEXT NOT NULL,
    env_uuid            TEXT NOT NULL,
    seq                 INTEGER NOT NULL,
    status              TEXT NOT NULL,
    action              TEXT NOT NULL,
    resource_env        TEXT NOT NULL,
    resource_kind       TEXT NOT NULL,
    resource_name       TEXT NOT NULL,
    before_sha256       TEXT,
    after_sha256        TEXT,
    attempt             INTEGER NOT NULL,
    source              TEXT NOT NULL,
    produced_at         REAL NOT NULL,
    received_at         REAL NOT NULL,
    signature           TEXT NOT NULL,
    raw_json            TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_receipts_op ON receipts(op_id);
CREATE INDEX IF NOT EXISTS idx_receipts_step ON receipts(step_id);
CREATE INDEX IF NOT EXISTS idx_receipts_env ON receipts(env_id);

CREATE TABLE IF NOT EXISTS ledger_events (
    seq                 INTEGER PRIMARY KEY AUTOINCREMENT,
    ts                  REAL NOT NULL,
    kind                TEXT NOT NULL,
    op_id               TEXT,
    env_id              TEXT,
    payload_json        TEXT NOT NULL DEFAULT '{}'
);

CREATE TABLE IF NOT EXISTS backups (
    backup_id           TEXT PRIMARY KEY,
    path                TEXT NOT NULL,
    origin_env_id       TEXT NOT NULL,
    origin_env_uuid     TEXT NOT NULL,
    created_at          REAL NOT NULL,
    manifest_sha256     TEXT NOT NULL,
    note                TEXT,
    summary_json        TEXT NOT NULL DEFAULT '{}'
);

CREATE TABLE IF NOT EXISTS inbox_messages (
    msg_id              TEXT PRIMARY KEY,
    received_at         REAL NOT NULL,
    source              TEXT NOT NULL,
    channel_env         TEXT,
    path                TEXT,
    payload_json        TEXT NOT NULL,
    status              TEXT NOT NULL,
    reason              TEXT
);

CREATE TABLE IF NOT EXISTS receipt_rejections (
    rejection_id        TEXT PRIMARY KEY,
    received_at         REAL NOT NULL,
    msg_id              TEXT,
    channel_env         TEXT,
    claimed_env_id      TEXT,
    claimed_env_uuid    TEXT,
    op_id               TEXT,
    step_id             TEXT,
    reason              TEXT NOT NULL,
    detail_json         TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS queue_jobs (
    job_id              TEXT PRIMARY KEY,
    queue_name          TEXT NOT NULL,
    env_id              TEXT NOT NULL,
    op_id               TEXT NOT NULL,
    step_id             TEXT NOT NULL,
    payload_json        TEXT NOT NULL DEFAULT '{}',
    idempotency_key     TEXT UNIQUE,
    status              TEXT NOT NULL,
    attempts            INTEGER NOT NULL DEFAULT 0,
    enqueued_at         REAL NOT NULL,
    dequeued_at         REAL,
    finished_at         REAL,
    last_error          TEXT
);
CREATE INDEX IF NOT EXISTS idx_jobs_claim ON queue_jobs(queue_name, status, enqueued_at);
CREATE INDEX IF NOT EXISTS idx_jobs_op ON queue_jobs(op_id);
CREATE INDEX IF NOT EXISTS idx_jobs_status ON queue_jobs(status);
"""


class Ledger:
    """Thread-safe SQLite-backed ledger."""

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
        self.conn.execute("PRAGMA foreign_keys=ON")
        self.conn.execute("PRAGMA busy_timeout=5000")
        with self._lock:
            self.conn.executescript(SCHEMA)

    def close(self) -> None:
        with self._lock:
            self.conn.close()

    # -- low level ---------------------------------------------------------

    def _exec(self, sql: str, params: tuple = ()) -> sqlite3.Cursor:
        return self.conn.execute(sql, params)

    def _query_one(self, sql: str, params: tuple = ()) -> sqlite3.Row | None:
        with self._lock:
            return self.conn.execute(sql, params).fetchone()

    def _query_all(self, sql: str, params: tuple = ()) -> list[sqlite3.Row]:
        with self._lock:
            return list(self.conn.execute(sql, params).fetchall())

    def add_event(
        self,
        kind: str,
        *,
        op_id: str | None = None,
        env_id: str | None = None,
        payload: dict[str, Any] | None = None,
    ) -> int:
        with self._lock:
            cur = self.conn.execute(
                "INSERT INTO ledger_events(ts, kind, op_id, env_id, payload_json) "
                "VALUES (?, ?, ?, ?, ?)",
                (now_ts(), kind, op_id, env_id, json.dumps(payload or {}, ensure_ascii=False)),
            )
            return int(cur.lastrowid)

    def last_event_seq(self) -> int:
        row = self._query_one("SELECT COALESCE(MAX(seq), 0) AS m FROM ledger_events")
        return int(row["m"]) if row else 0

    # -- environments ------------------------------------------------------

    def register_environment(
        self,
        env_id: str,
        env_uuid: str,
        display_name: str,
        fingerprint: str,
    ) -> dict[str, Any]:
        """Insert the environment identity if absent (never overwrite)."""
        with self._lock:
            self.conn.execute(
                "INSERT OR IGNORE INTO environments"
                "(env_id, env_uuid, name, display_name, fingerprint, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (env_id, env_uuid, env_id, display_name, fingerprint, now_ts()),
            )
            row = self.conn.execute(
                "SELECT * FROM environments WHERE env_id=?", (env_id,)
            ).fetchone()
            return dict(row)

    def get_environment(self, env_id: str) -> dict[str, Any] | None:
        row = self._query_one("SELECT * FROM environments WHERE env_id=?", (env_id,))
        return dict(row) if row else None

    def get_environment_by_uuid(self, env_uuid: str) -> dict[str, Any] | None:
        row = self._query_one("SELECT * FROM environments WHERE env_uuid=?", (env_uuid,))
        return dict(row) if row else None

    def list_environments(self) -> list[dict[str, Any]]:
        return [dict(r) for r in self._query_all("SELECT * FROM environments ORDER BY env_id")]

    # -- operations --------------------------------------------------------

    def create_operation(
        self,
        *,
        op_id: str,
        env_id: str,
        env_uuid: str,
        kind: str,
        bundle_id: str | None = None,
        bundle_version: str | None = None,
        parent_op_id: str | None = None,
        backup_id: str | None = None,
        idempotency_key: str | None = None,
        params: dict[str, Any] | None = None,
        status: str = OP_CREATED,
    ) -> dict[str, Any]:
        ts = now_ts()
        with self._lock:
            try:
                self.conn.execute(
                    "INSERT INTO operations(op_id, env_id, env_uuid, kind, status, "
                    "bundle_id, bundle_version, parent_op_id, backup_id, idempotency_key, "
                    "params_json, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        op_id, env_id, env_uuid, kind, status, bundle_id, bundle_version,
                        parent_op_id, backup_id, idempotency_key,
                        json.dumps(params or {}, ensure_ascii=False), ts,
                    ),
                )
            except sqlite3.IntegrityError:
                if idempotency_key:
                    row = self.conn.execute(
                        "SELECT * FROM operations WHERE idempotency_key=?",
                        (idempotency_key,),
                    ).fetchone()
                    return dict(row)
                raise
            self.add_event("operation.created", op_id=op_id, env_id=env_id,
                           payload={"kind": kind})
            return self.get_operation(op_id)  # type: ignore[return-value]

    def get_operation(self, op_id: str) -> dict[str, Any] | None:
        row = self._query_one("SELECT * FROM operations WHERE op_id=?", (op_id,))
        if not row:
            return None
        d = dict(row)
        d["params"] = json.loads(d.pop("params_json") or "{}")
        return d

    def list_operations(
        self, env_id: str | None = None, status: str | None = None
    ) -> list[dict[str, Any]]:
        sql = "SELECT * FROM operations WHERE 1=1"
        params: list[Any] = []
        if env_id:
            sql += " AND env_id=?"
            params.append(env_id)
        if status:
            sql += " AND status=?"
            params.append(status)
        sql += " ORDER BY created_at"
        out = []
        for row in self._query_all(sql, tuple(params)):
            d = dict(row)
            d["params"] = json.loads(d.pop("params_json") or "{}")
            out.append(d)
        return out

    def update_operation_status(
        self, op_id: str, status: str, *, error: str | None = None, finish: bool = False
    ) -> None:
        with self._lock:
            if finish:
                self.conn.execute(
                    "UPDATE operations SET status=?, error=?, finished_at=? WHERE op_id=?",
                    (status, error, now_ts(), op_id),
                )
            elif status == OP_RUNNING:
                self.conn.execute(
                    "UPDATE operations SET status=?, started_at=COALESCE(started_at, ?) "
                    "WHERE op_id=?",
                    (status, now_ts(), op_id),
                )
            else:
                self.conn.execute(
                    "UPDATE operations SET status=?, error=? WHERE op_id=?",
                    (status, error, op_id),
                )
            self.add_event("operation.status", op_id=op_id, payload={"status": status,
                                                                      "error": error})

    # -- steps -------------------------------------------------------------

    def add_step(
        self,
        *,
        step_id: str,
        op_id: str,
        env_id: str,
        env_uuid: str,
        seq: int,
        action: str,
        kind: str,
        target_name: str,
        plan: dict[str, Any],
        compensates_step_id: str | None = None,
        status: str = ST_PENDING,
    ) -> dict[str, Any]:
        ts = now_ts()
        with self._lock:
            self.conn.execute(
                "INSERT INTO steps(step_id, op_id, env_id, env_uuid, seq, action, kind, "
                "target_name, plan_json, status, attempts, compensates_step_id, "
                "created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    step_id, op_id, env_id, env_uuid, seq, action, kind, target_name,
                    json.dumps(plan, ensure_ascii=False), status, 0, compensates_step_id,
                    ts, ts,
                ),
            )
        return self.get_step(step_id)  # type: ignore[return-value]

    def get_step(self, step_id: str) -> dict[str, Any] | None:
        row = self._query_one("SELECT * FROM steps WHERE step_id=?", (step_id,))
        if not row:
            return None
        d = dict(row)
        d["plan"] = json.loads(d.pop("plan_json") or "{}")
        return d

    def list_steps(self, op_id: str) -> list[dict[str, Any]]:
        out = []
        for row in self._query_all(
            "SELECT * FROM steps WHERE op_id=? ORDER BY seq", (op_id,)
        ):
            d = dict(row)
            d["plan"] = json.loads(d.pop("plan_json") or "{}")
            out.append(d)
        return out

    def list_unfinished_steps(self, op_id: str) -> list[dict[str, Any]]:
        out = []
        for row in self._query_all(
            "SELECT * FROM steps WHERE op_id=? AND status NOT IN (?, ?) ORDER BY seq",
            (op_id, "succeeded", "skipped"),
        ):
            d = dict(row)
            d["plan"] = json.loads(d.pop("plan_json") or "{}")
            out.append(d)
        return out

    def mark_step_running(self, step_id: str) -> int:
        with self._lock:
            self.conn.execute(
                "UPDATE steps SET status=?, attempts=attempts+1, updated_at=? WHERE step_id=?",
                (ST_RUNNING, now_ts(), step_id),
            )
            row = self.conn.execute(
                "SELECT attempts FROM steps WHERE step_id=?", (step_id,)
            ).fetchone()
            return int(row["attempts"])

    def mark_step_status(
        self, step_id: str, status: str, *, error: str | None = None
    ) -> None:
        with self._lock:
            self.conn.execute(
                "UPDATE steps SET status=?, error=?, updated_at=? WHERE step_id=?",
                (status, error, now_ts(), step_id),
            )

    def commit_step_receipt(self, step: dict[str, Any], receipt: dict[str, Any],
                            step_status: str = "succeeded") -> None:
        """Atomically persist a receipt and move the step to its terminal status."""
        with self._lock:
            try:
                self.conn.execute("BEGIN IMMEDIATE")
                self.conn.execute(
                    "INSERT INTO receipts(receipt_id, envelope_id, op_id, step_id, env_id, "
                    "env_uuid, seq, status, action, resource_env, resource_kind, "
                    "resource_name, before_sha256, after_sha256, attempt, source, "
                    "produced_at, received_at, signature, raw_json) "
                    "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        receipt["receipt_id"], receipt.get("envelope_id"),
                        receipt["op_id"], receipt["step_id"], receipt["env_id"],
                        receipt["env_uuid"], receipt["seq"], receipt["status"],
                        receipt["action"], receipt["resource"]["env_id"],
                        receipt["resource"]["kind"], receipt["resource"]["name"],
                        receipt.get("before_sha256"), receipt.get("after_sha256"),
                        receipt.get("attempt", 1), receipt.get("source", "executor"),
                        receipt["produced_at"], now_ts(), receipt.get("signature", ""),
                        json.dumps(receipt, ensure_ascii=False),
                    ),
                )
                self.conn.execute(
                    "UPDATE steps SET status=?, error=NULL, updated_at=? WHERE step_id=?",
                    (step_status, now_ts(), step["step_id"]),
                )
                self.conn.execute(
                    "INSERT INTO ledger_events(ts, kind, op_id, env_id, payload_json) "
                    "VALUES (?,?,?,?,?)",
                    (now_ts(), "receipt.committed", receipt["op_id"], receipt["env_id"],
                     json.dumps({"step_id": receipt["step_id"],
                                 "receipt_id": receipt["receipt_id"],
                                 "status": receipt["status"],
                                 "source": receipt.get("source")}, ensure_ascii=False)),
                )
                self.conn.execute("COMMIT")
            except Exception:
                self.conn.execute("ROLLBACK")
                raise

    def record_failed_attempt(self, step: dict[str, Any], receipt: dict[str, Any]) -> None:
        """Persist a failed-attempt receipt without terminating the step."""
        with self._lock:
            self.conn.execute(
                "INSERT OR IGNORE INTO receipts(receipt_id, envelope_id, op_id, step_id, "
                "env_id, env_uuid, seq, status, action, resource_env, resource_kind, "
                "resource_name, before_sha256, after_sha256, attempt, source, produced_at, "
                "received_at, signature, raw_json) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    receipt["receipt_id"], receipt.get("envelope_id"),
                    receipt["op_id"], receipt["step_id"], receipt["env_id"],
                    receipt["env_uuid"], receipt["seq"], "failed", receipt["action"],
                    receipt["resource"]["env_id"], receipt["resource"]["kind"],
                    receipt["resource"]["name"], receipt.get("before_sha256"),
                    receipt.get("after_sha256"), receipt.get("attempt", 1),
                    receipt.get("source", "executor"), receipt["produced_at"], now_ts(),
                    receipt.get("signature", ""), json.dumps(receipt, ensure_ascii=False),
                ),
            )
            self.conn.execute(
                "UPDATE steps SET error=?, updated_at=? WHERE step_id=?",
                (receipt.get("error") or "step failed", now_ts(), step["step_id"]),
            )

    def get_receipt(self, receipt_id: str) -> dict[str, Any] | None:
        row = self._query_one("SELECT * FROM receipts WHERE receipt_id=?", (receipt_id,))
        return dict(row) if row else None

    def receipt_id_exists(self, receipt_id: str) -> bool:
        return self._query_one(
            "SELECT 1 FROM receipts WHERE receipt_id=?", (receipt_id,)
        ) is not None

    def list_receipts(self, op_id: str | None = None, env_id: str | None = None) -> list[dict]:
        sql = "SELECT * FROM receipts WHERE 1=1"
        params: list[Any] = []
        if op_id:
            sql += " AND op_id=?"
            params.append(op_id)
        if env_id:
            sql += " AND env_id=?"
            params.append(env_id)
        sql += " ORDER BY received_at, rowid"
        return [dict(r) for r in self._query_all(sql, tuple(params))]

    def successful_receipt_for_step(self, step_id: str) -> dict[str, Any] | None:
        row = self._query_one(
            "SELECT * FROM receipts WHERE step_id=? AND status IN ('succeeded','reconciled') "
            "ORDER BY received_at DESC LIMIT 1",
            (step_id,),
        )
        return dict(row) if row else None

    # -- backups -----------------------------------------------------------

    def add_backup_record(
        self, *, backup_id: str, path: str, origin_env_id: str, origin_env_uuid: str,
        manifest_sha256: str, note: str | None, summary: dict[str, Any]
    ) -> None:
        with self._lock:
            self.conn.execute(
                "INSERT INTO backups(backup_id, path, origin_env_id, origin_env_uuid, "
                "created_at, manifest_sha256, note, summary_json) VALUES (?,?,?,?,?,?,?,?)",
                (backup_id, path, origin_env_id, origin_env_uuid, now_ts(),
                 manifest_sha256, note, json.dumps(summary, ensure_ascii=False)),
            )
            self.add_event("backup.created", env_id=origin_env_id,
                           payload={"backup_id": backup_id, "path": path})

    def get_backup_record(self, backup_id: str) -> dict[str, Any] | None:
        row = self._query_one("SELECT * FROM backups WHERE backup_id=?", (backup_id,))
        if not row:
            return None
        d = dict(row)
        d["summary"] = json.loads(d.pop("summary_json") or "{}")
        return d

    def list_backups(self, env_id: str | None = None) -> list[dict[str, Any]]:
        sql = "SELECT * FROM backups WHERE 1=1"
        params: tuple = ()
        if env_id:
            sql += " AND origin_env_id=?"
            params = (env_id,)
        sql += " ORDER BY created_at DESC"
        out = []
        for row in self._query_all(sql, params):
            d = dict(row)
            d["summary"] = json.loads(d.pop("summary_json") or "{}")
            out.append(d)
        return out

    # -- inbox / rejections ------------------------------------------------

    def add_inbox_message(
        self, *, msg_id: str, source: str, payload: dict[str, Any],
        status: str, channel_env: str | None = None, path: str | None = None,
        reason: str | None = None,
    ) -> None:
        with self._lock:
            self.conn.execute(
                "INSERT INTO inbox_messages(msg_id, received_at, source, channel_env, "
                "path, payload_json, status, reason) VALUES (?,?,?,?,?,?,?,?)",
                (msg_id, now_ts(), source, channel_env, path,
                 json.dumps(payload, ensure_ascii=False), status, reason),
            )

    def add_rejection(
        self, *, msg_id: str | None, channel_env: str | None, claimed_env_id: str | None,
        claimed_env_uuid: str | None, op_id: str | None, step_id: str | None,
        reason: str, detail: dict[str, Any],
    ) -> str:
        rejection_id = new_id("rej")
        with self._lock:
            self.conn.execute(
                "INSERT INTO receipt_rejections(rejection_id, received_at, msg_id, "
                "channel_env, claimed_env_id, claimed_env_uuid, op_id, step_id, reason, "
                "detail_json) VALUES (?,?,?,?,?,?,?,?,?,?)",
                (rejection_id, now_ts(), msg_id, channel_env, claimed_env_id,
                 claimed_env_uuid, op_id, step_id, reason,
                 json.dumps(detail, ensure_ascii=False)),
            )
            self.add_event("receipt.rejected_scope", env_id=claimed_env_id,
                           op_id=op_id, payload={"reason": reason, "rejection_id": rejection_id,
                                                 "channel_env": channel_env})
        return rejection_id

    def list_rejections(self) -> list[dict[str, Any]]:
        return [dict(r) for r in self._query_all(
            "SELECT * FROM receipt_rejections ORDER BY received_at")]

    def list_inbox_messages(self, status: str | None = None) -> list[dict[str, Any]]:
        if status:
            rows = self._query_all(
                "SELECT * FROM inbox_messages WHERE status=? ORDER BY received_at", (status,))
        else:
            rows = self._query_all("SELECT * FROM inbox_messages ORDER BY received_at")
        return [dict(r) for r in rows]

    # -- durable queue ------------------------------------------------------

    def enqueue_job(
        self, *, job_id: str, queue_name: str, env_id: str, op_id: str, step_id: str,
        payload: dict[str, Any] | None = None, idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        ts = now_ts()
        with self._lock:
            try:
                self.conn.execute(
                    "INSERT INTO queue_jobs(job_id, queue_name, env_id, op_id, step_id, "
                    "payload_json, idempotency_key, status, attempts, enqueued_at) "
                    "VALUES (?,?,?,?,?,?,?,?,?,?)",
                    (job_id, queue_name, env_id, op_id, step_id,
                     json.dumps(payload or {}, ensure_ascii=False), idempotency_key,
                     "pending", 0, ts),
                )
            except sqlite3.IntegrityError:
                if idempotency_key:
                    row = self.conn.execute(
                        "SELECT * FROM queue_jobs WHERE idempotency_key=?",
                        (idempotency_key,)).fetchone()
                    return dict(row)
                raise
        return self.get_job(job_id)  # type: ignore[return-value]

    def get_job(self, job_id: str) -> dict[str, Any] | None:
        row = self._query_one("SELECT * FROM queue_jobs WHERE job_id=?", (job_id,))
        return dict(row) if row else None

    def claim_next(self, queue_names: Iterable[str], worker_id: str = "w") -> dict[str, Any] | None:
        """Atomically claim the oldest pending job in any of ``queue_names``."""
        names = list(queue_names)
        if not names:
            return None
        placeholders = ",".join("?" for _ in names)
        with self._lock:
            try:
                self.conn.execute("BEGIN IMMEDIATE")
                row = self.conn.execute(
                    f"SELECT job_id FROM queue_jobs WHERE queue_name IN ({placeholders}) "
                    "AND status='pending' ORDER BY enqueued_at, rowid LIMIT 1",
                    tuple(names),
                ).fetchone()
                if row is None:
                    self.conn.execute("COMMIT")
                    return None
                job_id = row["job_id"]
                self.conn.execute(
                    "UPDATE queue_jobs SET status='running', dequeued_at=?, "
                    "attempts=attempts+1 WHERE job_id=?",
                    (now_ts(), job_id),
                )
                self.conn.execute("COMMIT")
            except Exception:
                self.conn.execute("ROLLBACK")
                raise
        job = self.get_job(job_id)
        assert job is not None
        return job

    def complete_job(self, job_id: str, status: str = "done", *, error: str | None = None) -> None:
        with self._lock:
            self.conn.execute(
                "UPDATE queue_jobs SET status=?, finished_at=?, last_error=? WHERE job_id=?",
                (status, now_ts(), error, job_id),
            )

    def requeue_job(self, job_id: str, error: str) -> None:
        """Put a failed claim back to pending for retry (attempts retained)."""
        with self._lock:
            self.conn.execute(
                "UPDATE queue_jobs SET status='pending', dequeued_at=NULL, "
                "last_error=? WHERE job_id=?",
                (error, job_id),
            )

    def reset_running_jobs(self, queue_names: Iterable[str] | None = None) -> int:
        """Crash recovery: jobs left ``running`` by a dead worker are re-queued."""
        with self._lock:
            if queue_names:
                names = list(queue_names)
                ph = ",".join("?" for _ in names)
                cur = self.conn.execute(
                    f"UPDATE queue_jobs SET status='pending', dequeued_at=NULL "
                    f"WHERE status='running' AND queue_name IN ({ph})",
                    tuple(names),
                )
            else:
                cur = self.conn.execute(
                    "UPDATE queue_jobs SET status='pending', dequeued_at=NULL "
                    "WHERE status='running'")
            return int(cur.rowcount)

    def count_jobs(
        self, queue_names: Iterable[str] | None = None,
        statuses: tuple[str, ...] = ("pending", "running"),
    ) -> int:
        sql = "SELECT COUNT(*) AS c FROM queue_jobs WHERE status IN (%s)" % ",".join(
            "?" for _ in statuses)
        params: list[Any] = list(statuses)
        if queue_names:
            names = list(queue_names)
            sql += " AND queue_name IN (%s)" % ",".join("?" for _ in names)
            params.extend(names)
        row = self._query_one(sql, tuple(params))
        return int(row["c"]) if row else 0

    def list_jobs(self, queue_name: str | None = None) -> list[dict[str, Any]]:
        if queue_name:
            rows = self._query_all(
                "SELECT * FROM queue_jobs WHERE queue_name=? ORDER BY enqueued_at, rowid",
                (queue_name,))
        else:
            rows = self._query_all(
                "SELECT * FROM queue_jobs ORDER BY enqueued_at, rowid")
        return [dict(r) for r in rows]

    def pending_ops(self) -> list[dict[str, Any]]:
        """Operations that never reached a terminal status (crash recovery)."""
        return [dict(r) for r in self._query_all(
            "SELECT * FROM operations WHERE status IN (?, ?) ORDER BY created_at",
            (OP_CREATED, OP_RUNNING))]

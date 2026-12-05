"""The guided end-to-end scenario that exercises the task's safety claims.

Run with ``python -m delivery_executor.cli demo``.  It builds a fresh local
state directory and walks through:

1. shared template bundle deployed to BOTH test and staging (same resource
   names, similar instance labels);
2. a TEST backup, then a newer test-only configuration drift;
3. restoring the old TEST backup while the operator context is ``staging``
   -- compensation must land only in the test namespace, staging's actual
   resources must keep their hashes;
4. strict-context refusal and tampered-backup refusal;
5. concurrent per-environment rollback of both environments;
6. a late receipt originating in staging delivered through the test channel
   (plus an identity-contradictory re-signed envelope) -- both must be
   quarantined/rejected and never posted to the test account; correct
   re-delivery via staging is idempotent;
7. an independent scope audit from the actual resource store at every step.

Every invariant is collected as a check; the returned report is written to
``reports/demo-report.json`` and the CLI exits non-zero if any check fails.
"""

from __future__ import annotations

import copy
import json
import shutil
from pathlib import Path
from typing import Any

from .config import load_bundle
from .errors import BackupIntegrityError, EnvironmentScopeMismatch
from .executor import bootstrap
from .ids import atomic_write_json, new_id, now_ts
from .model import ENV_IDS
from .queues import QueueRunner, enqueue_rollback_jobs, topology_from_name
from .receipts import ReceiptSigner, receipt_envelope_from_row
from .model import Receipt


def _sha_map(resources, env_id: str) -> dict[str, str]:
    return {r["name"]: r["sha256"] for r in resources.snapshot_env(env_id)}


def seed_both(state_dir: str | Path, bundle_dir: str | Path | None = None,
              latency_scale: float = 0.0) -> dict[str, Any]:
    """Bootstrap state and deploy the shared bundle to both environments."""
    ex = bootstrap(state_dir, latency_scale=latency_scale)
    bundle = load_bundle(bundle_dir)
    deploys = {}
    for env_id in ENV_IDS:
        op = ex.deploy(env_id, bundle)
        deploys[env_id] = {"op_id": op["op_id"], "status": op["status"]}
    return {"executor": ex, "bundle": bundle, "deploys": deploys}


def run_demo(
    state_dir: str | Path = "state/demo",
    reports_dir: str | Path = "reports",
    *,
    latency_scale: float = 0.0,
) -> dict[str, Any]:
    state_path = Path(state_dir)
    if state_path.exists():
        shutil.rmtree(state_path)
    reports_path = Path(reports_dir)
    reports_path.mkdir(parents=True, exist_ok=True)

    lines: list[str] = []
    checks: list[dict[str, Any]] = []

    def say(text: str = "") -> None:
        lines.append(text)
        print(text)

    def check(name: str, ok: bool, detail: str = "") -> bool:
        checks.append({"name": name, "ok": bool(ok), "detail": detail})
        say(f"  [{'PASS' if ok else 'FAIL'}] {name}" + (f" -- {detail}" if detail else ""))
        return bool(ok)

    say("=" * 78)
    say("本地配置执行器 · 环境身份与回执持久化 / 作用域隔离演示")
    say("=" * 78)

    # ------------------------------------------------------------------
    say("\n[1] 初始化状态目录并注册两个环境身份（同一批模板，相似实例名）")
    seeded = seed_both(state_path, latency_scale=latency_scale)
    ex = seeded["executor"]
    bundle = seeded["bundle"]
    identities = {e["env_id"]: e["env_uuid"] for e in ex.ledger.list_environments()}
    for env_id in ENV_IDS:
        say(f"    - {env_id:<8} uuid={identities[env_id]} "
            f"display={ex.require_env(env_id)['display_name']}")
    say(f"    模板包: {bundle['bundle_id']}@{bundle['bundle_version']} "
        f"包含 {len(bundle['templates'])} 个模板；两环境资源同名: "
        + ", ".join(t["name"] for t in bundle["templates"]))

    staging_before = _sha_map(ex.resources, "staging")
    test_seed = _sha_map(ex.resources, "test")
    audit = ex.resources.audit_against_ledger(ex.ledger)
    check("seed audit clean from actual resource state", audit.ok,
          f"{sum(c.ok for c in audit.checks)}/{len(audit.checks)} checks")

    # ------------------------------------------------------------------
    say("\n[2] 为【测试环境 test】创建旧备份（备份内嵌原始环境身份）")
    backup_path, backup_bundle = ex.backups.create_backup(
        "test", note="demo: old known-good backup of test")
    backup_id = backup_bundle["backup_id"]
    say(f"    备份文件: {backup_path}")
    say(f"    backup_id={backup_id} origin="
        f"{backup_bundle['origin']['env_id']} uuid={backup_bundle['origin']['env_uuid'][:8]}")
    check("backup origin is test with persistent uuid",
          backup_bundle["origin"]["env_id"] == "test"
          and backup_bundle["origin"]["env_uuid"] == identities["test"])

    # ------------------------------------------------------------------
    say("\n[3] 时间推移：仅 test 部署更新的模板修订（制造备份后的漂移）")
    newer_bundle = copy.deepcopy(bundle)
    newer_bundle["bundle_version"] = "2026.12.9999-drift"
    newer_bundle["shared_params"]["template_revision"] = "2026.12"
    newer_op = ex.deploy("test", newer_bundle)
    test_drift = _sha_map(ex.resources, "test")
    drifted = [n for n in test_seed if test_seed[n] != test_drift[n]]
    say(f"    新部署 op={newer_op['op_id']} status={newer_op['status']}; "
        f"内容变化的资源: {drifted}")
    check("test drifted after backup", bool(drifted), f"{len(drifted)} coordinates changed")
    staging_after_drift = _sha_map(ex.resources, "staging")
    check("staging unaffected by test-only new deploy",
          staging_after_drift == staging_before)

    # ------------------------------------------------------------------
    say("\n[4] 以【预发 staging 上下文】恢复 test 的旧备份 —— 补偿只能作用于原环境")
    restored_op, plan = ex.restore_backup(
        backup_path, context_env="staging", strict_context=False)
    say(f"    恢复 op={restored_op['op_id']} status={restored_op['status']}")
    say(f"    计划作用域 scope_env={plan.scope_env_id}  "
        f"restore={plan.summary['restore_steps']} delete={plan.summary['delete_steps']} "
        f"unchanged={plan.summary['unchanged']}")
    say(f"    上下文告警: {plan.context_warning}")
    touched = ex.resources.events_for_op(restored_op["op_id"])
    foreign = [e for e in touched if e["env_id"] != "test"]
    check("restore plan scoped to backup origin (test)",
          plan.scope_env_id == "test" and not foreign,
          f"{len(touched)} resource events, {len(foreign)} foreign-env")
    test_restored = _sha_map(ex.resources, "test")
    check("test actual resources back to backup snapshot",
          test_restored == test_seed,
          "all three coordinates match backup sha" if test_restored == test_seed
          else f"mismatch: { {k: (test_restored.get(k), test_seed.get(k)) for k in test_seed} }")
    staging_after_restore = _sha_map(ex.resources, "staging")
    check("staging actual resources untouched by test restore",
          staging_after_restore == staging_before,
          "staging hashes identical before/after restore")

    audit_restore = ex.resources.audit_against_ledger(ex.ledger)
    check("audit after restore: receipts converge with actual state", audit_restore.ok)

    # ------------------------------------------------------------------
    say("\n[5] 防护性负例：严格上下文错配必须拒绝；篡改备份必须拒绝")
    mismatch_refused = False
    try:
        ex.restore_backup(backup_path, context_env="staging", strict_context=True)
    except EnvironmentScopeMismatch as exc:
        mismatch_refused = True
        say(f"    严格上下文拒绝: {exc}")
    check("strict wrong-context restore refused", mismatch_refused)

    tampered_path = state_path / "backups" / "tampered-test-backup.json"
    tampered = json.loads(Path(backup_path).read_text(encoding="utf-8"))
    tampered["resources"][0]["content"] = tampered["resources"][0]["content"] + "\n# tampered\n"
    atomic_write_json(tampered_path, tampered)
    tamper_refused = False
    try:
        ex.backups.load_verified(tampered_path)
    except BackupIntegrityError as exc:
        tamper_refused = True
        say(f"    篡改备份拒绝: {exc}")
    check("tampered backup fails checksum verification", tamper_refused)

    # Rewritten-origin backup (re-signed is impossible without the key; the
    # checksum covers the origin block, so editing origin alone breaks it).
    origin_rewrite = json.loads(Path(backup_path).read_text(encoding="utf-8"))
    origin_rewrite["origin"]["env_id"] = "staging"
    origin_path = state_path / "backups" / "origin-rewrite-backup.json"
    atomic_write_json(origin_path, origin_rewrite)
    origin_refused = False
    try:
        ex.backups.load_verified(origin_path)
    except BackupIntegrityError:
        origin_refused = True
    check("origin-rewritten backup rejected by checksum", origin_refused)

    # ------------------------------------------------------------------
    say("\n[6] 并发回退：test 与 staging 同时撤销（分环境队列，互不阻塞）")
    seed_test_op = seeded["deploys"]["test"]["op_id"]
    plans = [
        ex.plan_rollback("test", deploy_op_id=seed_test_op),
        ex.plan_rollback("staging"),
    ]
    for p in plans:
        say(f"    rollback op={p['op']['op_id']} env={p['op']['env_id']} "
            f"steps={len(p['steps'])} parent={p['op']['parent_op_id']}")
    specs = topology_from_name("per-env", 1)
    started = now_ts()
    enqueue_rollback_jobs(ex.ledger, plans, specs)
    runner = QueueRunner(ex.ledger, ex, specs)
    runner.start()
    metrics = runner.drain()
    settle = runner.env_settle_times(metrics.started_at)
    for env_id in ENV_IDS:
        s = settle.get(env_id, {})
        say(f"    {env_id:<8} 撤销完成耗时(相对启动)={s.get('settle_ms')} ms "
            f"jobs={s.get('done_jobs')}/{s.get('total_jobs')}")
    check("concurrent per-env rollback drained all jobs",
          metrics.summary()["jobs_failed"] == 0
          and metrics.summary()["jobs_done"] == 6,
          json.dumps(metrics.summary()["per_env"], ensure_ascii=False))

    audit_rb = ex.resources.audit_against_ledger(ex.ledger)
    check("audit after rollback: scope + convergence clean", audit_rb.ok)
    for env_id in ENV_IDS:
        coords = ex.resources.list_coordinates(env_id)
        all_absent = all(c["state"] == "absent" for c in coords)
        check(f"actual {env_id} resources revoked (absent)", all_absent,
              f"{sum(1 for c in coords if c['state']=='absent')}/{len(coords)} absent")
    # Explicit scope check from resource events of the two rollback ops.
    rb_scope_ok = True
    for p in plans:
        op_id = p["op"]["op_id"]
        evs = ex.resources.events_for_op(op_id)
        bad = [e for e in evs if e["env_id"] != p["op"]["env_id"]]
        rb_scope_ok = rb_scope_ok and not bad and len(evs) == 3
    check("each rollback op touched only its own env coordinates (from resource events)",
          rb_scope_ok)

    # ------------------------------------------------------------------
    say("\n[7] 晚回执串账攻击：staging 的回执迟到，被投到 test 通道")
    stg_receipts = ex.ledger.list_receipts(env_id="staging")
    stg_gateway_rcpt = None
    for row in reversed(stg_receipts):
        if row["resource_name"] == "edge-gateway" and row["status"] == "succeeded":
            stg_gateway_rcpt = row
            break
    check("found a real staging edge-gateway receipt to replay",
          stg_gateway_rcpt is not None)
    if stg_gateway_rcpt is None:  # pragma: no cover
        raise RuntimeError("missing staging receipt")

    envelope = receipt_envelope_from_row(stg_gateway_rcpt)
    test_ops_before = {o["op_id"]: o["status"]
                        for o in ex.ledger.list_operations(env_id="test")}
    test_receipts_before = len(ex.ledger.list_receipts(env_id="test"))

    # 7a. Genuine staging receipt arriving via the TEST channel.
    res_wrong_channel = ex.ingester.ingest_dict(
        copy.deepcopy(envelope), arrived_via_env="test", source="late-delivery")
    say(f"    错通道晚回执摄入结果: accepted={res_wrong_channel.accepted} "
        f"reason={res_wrong_channel.reason}")
    check("staging late receipt via test channel rejected (no cross-account posting)",
          (not res_wrong_channel.accepted
           and res_wrong_channel.reason == "late_receipt_wrong_channel"),
          res_wrong_channel.reason)

    # 7b. Identity-contradictory envelope: claims env_id=test but keeps the
    #     staging operation binding; re-signed by the local key like a
    #     misconfigured producer would.  Must fail identity binding.
    forged = Receipt.from_dict(copy.deepcopy(envelope))
    forged.env_id = "test"
    forged.receipt_id = new_id("rcpt")
    ReceiptSigner(ex.key).sign(forged)
    res_forged = ex.ingester.ingest_dict(
        forged.to_dict(), arrived_via_env="test", source="misconfigured-producer")
    say(f"    身份矛盾回执摄入结果: accepted={res_forged.accepted} "
        f"reason={res_forged.reason}")
    check("identity-contradictory receipt rejected",
          (not res_forged.accepted
           and res_forged.reason == "environment_identity_mismatch"),
          res_forged.reason)

    # 7c. Same genuine receipt re-delivered through the correct staging channel
    #     -> idempotent duplicate, still booked to staging only.
    res_correct = ex.ingester.ingest_dict(
        copy.deepcopy(envelope), arrived_via_env="staging", source="late-delivery")
    say(f"    正确通道重投: accepted={res_correct.accepted} duplicate="
        f"{res_correct.duplicate} reason={res_correct.reason}")
    check("correct-channel re-delivery is idempotent duplicate",
          res_correct.accepted and res_correct.duplicate
          and res_correct.posted_env_id == "staging")

    test_receipts_after = len(ex.ledger.list_receipts(env_id="test"))
    test_ops_after = {o["op_id"]: o["status"]
                      for o in ex.ledger.list_operations(env_id="test")}
    check("test ledger account unchanged by the foreign late receipts",
          test_receipts_after == test_receipts_before
          and test_ops_after == test_ops_before,
          f"test receipts {test_receipts_before}->{test_receipts_after}")

    # 7d. Filesystem inbox scan path: drop the misrouted envelope into inbox.
    inbox_file = ex.layout.inbox_dir / "late-staging-via-test.json"
    atomic_write_json(inbox_file, copy.deepcopy(envelope))
    scan_results = ex.ingester.scan_inbox(ex.layout.inbox_dir, channel_env="test")
    check("inbox scan quarantines misrouted late receipt",
          len(scan_results) == 1 and not scan_results[0].accepted
          and (ex.layout.quarantine_dir / inbox_file.name).exists())
    rejections = ex.ledger.list_rejections()
    check("all rejections durably recorded", len(rejections) >= 3,
          f"{len(rejections)} rejection rows")

    audit_final = ex.resources.audit_against_ledger(ex.ledger)
    check("final independent audit clean", audit_final.ok,
          "; ".join(v["detail"] for v in audit_final.violations) or "all checks ok")

    all_passed = all(c["ok"] for c in checks)
    report = {
        "all_passed": all_passed,
        "state_dir": str(state_path),
        "checks": checks,
        "summary": {
            "environments": identities,
            "backup_id": backup_id,
            "restore_op": restored_op["op_id"],
            "rollback": {p["op"]["env_id"]: p["op"]["op_id"] for p in plans},
            "queue_metrics": metrics.summary(),
            "env_settle": settle,
            "rejections": [
                {"reason": r["reason"], "channel_env": r["channel_env"],
                 "claimed_env_id": r["claimed_env_id"]}
                for r in rejections
            ],
            "audit_final": audit_final.to_dict(),
        },
        "transcript": lines,
    }
    out_json = reports_path / "demo-report.json"
    atomic_write_json(out_json, report, indent=2)
    say("\n" + "=" * 78)
    say(f"演示结论: {'全部 invariant 通过 ✅' if all_passed else '存在失败 ❌'}")
    say(f"结构化报告: {out_json}")
    say("=" * 78)
    return report

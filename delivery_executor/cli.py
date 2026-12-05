"""Command line interface for the delivery executor.

Examples
--------
::

    python -m delivery_executor.cli init --state-dir state
    python -m delivery_executor.cli seed
    python -m delivery_executor.cli deploy --env test
    python -m delivery_executor.cli rollback --env test
    python -m delivery_executor.cli rollback-concurrent --topology per-env
    python -m delivery_executor.cli backup create --env test
    python -m delivery_executor.cli restore --backup state/backups/backup-test-....json \\
        --context-env staging
    python -m delivery_executor.cli receipts ingest late.json --channel-env test
    python -m delivery_executor.cli audit
    python -m delivery_executor.cli demo
    python -m delivery_executor.cli benchmark --repeats 5
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path
from typing import Any

from . import __version__
from .benchmark import run_matrix
from .config import load_bundle
from .errors import (
    BackupIntegrityError,
    EnvironmentScopeMismatch,
    ExecutorError,
    IdentityError,
)
from .executor import CrashController, bootstrap, open_executor
from .ids import atomic_write_json
from .model import ENV_IDS
from .queues import (
    QueueRunner,
    enqueue_rollback_jobs,
    recover_operations,
    topology_from_name,
)
from .scenario import run_demo


def _print_json(obj: Any) -> None:
    print(json.dumps(obj, ensure_ascii=False, indent=2, default=str))


def _common(p: argparse.ArgumentParser) -> None:
    p.add_argument("--state-dir", default="state",
                  help="local state directory (ledger + resource DB + keys)")
    p.add_argument("--latency-scale", type=float, default=1.0,
                  help="scale simulated provider latencies (tests use small values)")
    p.add_argument("--json", action="store_true", help="machine-readable JSON output")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="delivery_executor",
        description="Local config deploy/rollback executor with env-scoped receipts.",
    )
    parser.add_argument("--version", action="version", version=f"delivery-executor {__version__}")
    sub = parser.add_subparsers(dest="command", required=True)

    p_init = sub.add_parser("init", help="create/open state dir and register env identities")
    _common(p_init)
    p_init.set_defaults(handler=cmd_init)

    p_id = sub.add_parser("identity", help="show persisted environment identities")
    _common(p_id)
    p_id.set_defaults(handler=cmd_identity)

    p_seed = sub.add_parser("seed", help="deploy the shared template bundle to both envs")
    _common(p_seed)
    p_seed.add_argument("--bundle", default=None, help="bundle directory (default: packaged 2026.11)")
    p_seed.add_argument("--envs", default=",".join(ENV_IDS), help="comma-separated env ids")
    p_seed.set_defaults(handler=cmd_seed)

    p_deploy = sub.add_parser("deploy", help="deploy the shared bundle to one environment")
    _common(p_deploy)
    p_deploy.add_argument("--env", required=True, choices=list(ENV_IDS))
    p_deploy.add_argument("--bundle", default=None)
    p_deploy.set_defaults(handler=cmd_deploy)

    p_rb = sub.add_parser("rollback", help="compensate the latest (or given) deploy of one env")
    _common(p_rb)
    p_rb.add_argument("--env", required=True, choices=list(ENV_IDS))
    p_rb.add_argument("--op", default=None, help="specific deploy op id to compensate")
    p_rb.set_defaults(handler=cmd_rollback)

    p_rc = sub.add_parser("rollback-concurrent",
                         help="concurrent multi-env rollback over a queue topology")
    _common(p_rc)
    p_rc.add_argument("--envs", default=",".join(ENV_IDS))
    p_rc.add_argument("--topology", choices=["shared", "shared-pool2", "per-env"],
                     default="per-env")
    p_rc.add_argument("--workers", type=int, default=None,
                     help="workers: total for shared, per queue for per-env")
    p_rc.add_argument("--crash-gap", default=None,
                     help="crash in receipt gap for ENV/KIND/NAME (e.g. test/config/edge-gateway)")
    p_rc.add_argument("--crash-after", type=int, default=None,
                     help="crash in the next receipt gap after N committed receipts")
    p_rc.add_argument("--hard-crash", action="store_true",
                     help="exit process with code 77 at crash point (real process kill)")
    p_rc.add_argument("--metrics-out", default=None, help="write metrics JSON here")
    p_rc.set_defaults(handler=cmd_rollback_concurrent)

    p_rec = sub.add_parser("recover", help="resume crashed rollback/restore operations")
    _common(p_rec)
    p_rec.add_argument("--env", default=None, choices=list(ENV_IDS))
    p_rec.add_argument("--topology", choices=["shared", "shared-pool2", "per-env"],
                       default="per-env")
    p_rec.add_argument("--workers", type=int, default=None)
    p_rec.add_argument("--metrics-out", default=None)
    p_rec.set_defaults(handler=cmd_recover)

    p_bk = sub.add_parser("backup", help="environment-scoped backups")
    bk_sub = p_bk.add_subparsers(dest="backup_command", required=True)
    p_bk_create = bk_sub.add_parser("create", help="create a backup for one env")
    _common(p_bk_create)
    p_bk_create.add_argument("--env", required=True, choices=list(ENV_IDS))
    p_bk_create.add_argument("--note", default=None)
    p_bk_create.add_argument("--out", default=None)
    p_bk_create.set_defaults(handler=cmd_backup_create)
    p_bk_list = bk_sub.add_parser("list", help="list persisted backup records")
    _common(p_bk_list)
    p_bk_list.add_argument("--env", default=None, choices=list(ENV_IDS))
    p_bk_list.set_defaults(handler=cmd_backup_list)

    p_rs = sub.add_parser("restore", help="restore a backup; compensation is scoped to its origin env")
    _common(p_rs)
    p_rs.add_argument("--backup", required=True, help="backup JSON path")
    p_rs.add_argument("--context-env", default=None,
                     help="ambient operator context (must NOT redirect scope)")
    p_rs.add_argument("--strict-context", action="store_true",
                     help="refuse when --context-env differs from backup origin")
    p_rs.set_defaults(handler=cmd_restore)

    p_rcpt = sub.add_parser("receipts", help="receipt inspection / async intake")
    rcpt_sub = p_rcpt.add_subparsers(dest="receipt_command", required=True)
    p_ing = rcpt_sub.add_parser("ingest", help="ingest one receipt envelope JSON")
    _common(p_ing)
    p_ing.add_argument("file", help="receipt envelope JSON file")
    p_ing.add_argument("--channel-env", default=None, choices=list(ENV_IDS),
                      help="channel through which the receipt arrived")
    p_ing.set_defaults(handler=cmd_receipt_ingest)
    p_scan = rcpt_sub.add_parser("inbox-scan", help="process all JSON files in state/inbox")
    _common(p_scan)
    p_scan.add_argument("--channel-env", default=None, choices=list(ENV_IDS))
    p_scan.set_defaults(handler=cmd_receipt_scan)
    p_ls = rcpt_sub.add_parser("list", help="list persisted receipts")
    _common(p_ls)
    p_ls.add_argument("--env", default=None, choices=list(ENV_IDS))
    p_ls.set_defaults(handler=cmd_receipt_list)

    p_au = sub.add_parser("audit", help="cross-check ledger receipts vs actual resource state")
    _common(p_au)
    p_au.set_defaults(handler=cmd_audit)

    p_demo = sub.add_parser("demo", help="run the full scope/isolation narrative scenario")
    p_demo.add_argument("--state-dir", default="state/demo")
    p_demo.add_argument("--reports-dir", default="reports")
    p_demo.add_argument("--latency-scale", type=float, default=0.0)
    p_demo.set_defaults(handler=cmd_demo)

    p_bench = sub.add_parser("benchmark", help="shared vs per-env queue recovery benchmark")
    p_bench.add_argument("--repeats", type=int, default=5)
    p_bench.add_argument("--latency-scale", type=float, default=1.0)
    p_bench.add_argument("--state-root", default="state/bench")
    p_bench.add_argument("--reports-dir", default="reports")
    p_bench.add_argument("--report-name", default="queue-recovery-benchmark")
    p_bench.set_defaults(handler=cmd_benchmark)

    return parser


# ---------------------------------------------------------------------------
# handlers
# ---------------------------------------------------------------------------


def cmd_init(args: argparse.Namespace) -> int:
    ex = bootstrap(args.state_dir)
    envs = ex.ledger.list_environments()
    if args.json:
        _print_json({"state_dir": args.state_dir, "environments": envs})
    else:
        print(f"Initialized state directory: {Path(args.state_dir).resolve()}")
        for e in envs:
            print(f"  env {e['env_id']:<8} uuid={e['env_uuid']} ({e['display_name']})")
        print(f"  identity file: {Path(args.state_dir)/'environment-identity.json'}")
    return 0


def cmd_identity(args: argparse.Namespace) -> int:
    ex = bootstrap(args.state_dir)
    envs = ex.ledger.list_environments()
    rejections = ex.ledger.list_rejections()
    if args.json:
        _print_json({"environments": envs, "rejection_count": len(rejections)})
    else:
        for e in envs:
            print(f"{e['env_id']:<8} {e['env_uuid']}  {e['display_name']}  fp={e['fingerprint']}")
    return 0


def _deploy_all(ex, args, envs: list[str], bundle) -> list[dict[str, Any]]:
    out = []
    for env_id in envs:
        op = ex.deploy(env_id, bundle)
        receipts = ex.ledger.list_receipts(op["op_id"])
        out.append({"env": env_id, "op_id": op["op_id"], "status": op["status"],
                    "steps": len(ex.ledger.list_steps(op["op_id"])),
                    "receipts": len(receipts)})
    return out


def cmd_seed(args: argparse.Namespace) -> int:
    ex = bootstrap(args.state_dir, latency_scale=args.latency_scale)
    bundle = load_bundle(args.bundle)
    envs = [e.strip() for e in args.envs.split(",") if e.strip()]
    results = _deploy_all(ex, args, envs, bundle)
    if args.json:
        _print_json({"bundle": {"id": bundle["bundle_id"], "version": bundle["bundle_version"]},
                     "deploys": results})
    else:
        print(f"Seeded bundle {bundle['bundle_id']}@{bundle['bundle_version']} into "
              f"{args.state_dir}")
        for r in results:
            print(f"  {r['env']:<8} op={r['op_id']} status={r['status']} "
                  f"steps={r['steps']} receipts={r['receipts']}")
    return 0 if all(r["status"] == "succeeded" for r in results) else 1


def cmd_deploy(args: argparse.Namespace) -> int:
    ex = bootstrap(args.state_dir, latency_scale=args.latency_scale)
    op = ex.deploy(args.env, load_bundle(args.bundle))
    if args.json:
        _print_json({"op": op, "steps": ex.ledger.list_steps(op["op_id"]),
                     "receipts": ex.ledger.list_receipts(op["op_id"])})
    else:
        print(f"deploy {args.env}: op={op['op_id']} status={op['status']}")
        for s in ex.ledger.list_steps(op["op_id"]):
            print(f"  step {s['seq']} {s['action']:<7} {s['target_name']:<20} "
                  f"-> {s['status']}")
    return 0 if op["status"] == "succeeded" else 1


def cmd_rollback(args: argparse.Namespace) -> int:
    ex = bootstrap(args.state_dir, latency_scale=args.latency_scale)
    op = ex.rollback(args.env, deploy_op_id=args.op)
    if args.json:
        _print_json({"op": op, "steps": ex.ledger.list_steps(op["op_id"]),
                     "receipts": ex.ledger.list_receipts(op["op_id"])})
    else:
        print(f"rollback {args.env}: op={op['op_id']} status={op['status']}")
        for s in ex.ledger.list_steps(op["op_id"]):
            print(f"  step {s['seq']} {s['action']:<7} {s['target_name']:<20} "
                  f"-> {s['status']}")
    return 0 if op["status"] == "succeeded" else 1


def cmd_rollback_concurrent(args: argparse.Namespace) -> int:
    ex = bootstrap(args.state_dir, latency_scale=args.latency_scale)
    specs = topology_from_name(args.topology, args.workers)
    env_ids = [e.strip() for e in args.envs.split(",") if e.strip()]
    plans = [ex.plan_rollback(e) for e in env_ids]

    crash = None
    if args.crash_gap or args.crash_after is not None:
        marker = Path(args.state_dir) / "crash-marker.json"
        if marker.exists():
            marker.unlink()
        crash = CrashController(
            gap_coord=args.crash_gap, after_receipts=args.crash_after,
            hard_exit=bool(args.hard_crash), marker_path=marker)
        ex.crash = crash

    t0 = time.perf_counter()
    job_ids = enqueue_rollback_jobs(ex.ledger, plans, specs)
    runner = QueueRunner(ex.ledger, ex, specs)
    runner.start()
    metrics = runner.drain()
    wall_ms = round((time.perf_counter() - t0) * 1000.0, 3)
    result = {
        "phase": "drained",
        "topology": args.topology,
        "queue_names": [s.queue_name for s in specs],
        "wall_ms": wall_ms,
        "jobs_enqueued": len(job_ids),
        "metrics": metrics.summary(),
        "env_settle": runner.env_settle_times(metrics.started_at),
        "executor_stats": dict(ex.stats),
        "crash_fired": crash.fired if crash else None,
    }
    if args.metrics_out:
        atomic_write_json(args.metrics_out, result)
    if args.json:
        _print_json(result)
    else:
        print(f"concurrent rollback topology={args.topology} wall={wall_ms}ms")
        for env_id, st in result["env_settle"].items():
            print(f"  {env_id:<8} settle={st['settle_ms']}ms jobs="
                  f"{st['done_jobs']}/{st['total_jobs']}")
        print(f"  queue wait max={result['metrics']['wait_max_ms']}ms "
              f"done={result['metrics']['jobs_done']} failed={result['metrics']['jobs_failed']}")
    return 0


def cmd_recover(args: argparse.Namespace) -> int:
    ex = bootstrap(args.state_dir, latency_scale=args.latency_scale)
    report = recover_operations(
        ex, args.topology, workers=args.workers, env_filter=args.env)
    if args.metrics_out:
        atomic_write_json(args.metrics_out, report)
    if args.json:
        _print_json(report)
    else:
        print(f"recovery topology={report['topology']} wall="
              f"{report['recovery_wall_ms']}ms reset={report['reset_running_jobs']} "
              f"backfilled={report['backfilled_jobs']}")
        print(f"  stats={report['executor_stats']}")
        for env_id, st in report["env_settle"].items():
            print(f"  {env_id:<8} settle={st['settle_ms']}ms")
    return 0


def cmd_backup_create(args: argparse.Namespace) -> int:
    ex = bootstrap(args.state_dir)
    path, bundle = ex.backups.create_backup(args.env, note=args.note, out_path=args.out)
    if args.json:
        _print_json({"path": str(path), "backup_id": bundle["backup_id"],
                     "origin": bundle["origin"], "resources": len(bundle["resources"]),
                     "checksum_sha256": bundle["checksum_sha256"]})
    else:
        print(f"Backup created for {args.env}: {path}")
        print(f"  backup_id={bundle['backup_id']} resources={len(bundle['resources'])}")
        print(f"  origin={bundle['origin']['env_id']} "
              f"uuid={bundle['origin']['env_uuid']}")
    return 0


def cmd_backup_list(args: argparse.Namespace) -> int:
    ex = bootstrap(args.state_dir)
    rows = ex.ledger.list_backups(args.env)
    if args.json:
        _print_json(rows)
    else:
        for r in rows:
            print(f"{r['created_at']:.0f} {r['backup_id']} origin={r['origin_env_id']:<8} "
                  f"resources={r['summary'].get('resources')} path={r['path']}")
    return 0


def cmd_restore(args: argparse.Namespace) -> int:
    ex = bootstrap(args.state_dir, latency_scale=args.latency_scale)
    try:
        op, plan = ex.restore_backup(
            args.backup, context_env=args.context_env,
            strict_context=args.strict_context)
    except (BackupIntegrityError, IdentityError, EnvironmentScopeMismatch) as exc:
        print(f"restore refused: {exc}", file=sys.stderr)
        return 3
    result = {
        "op_id": op["op_id"], "status": op["status"],
        "scope_env": plan.scope_env_id,
        "context_env": plan.context_env,
        "context_warning": plan.context_warning,
        "summary": plan.summary,
        "steps": [{"seq": s.seq, "action": s.action, "coord": s.ref.coord(),
                   "reason": s.reason} for s in plan.steps],
        "unchanged": plan.unchanged,
    }
    if args.json:
        _print_json(result)
    else:
        print(f"restore complete: op={op['op_id']} status={op['status']}")
        print(f"  scope environment: {plan.scope_env_id} (backup origin)")
        if plan.context_warning:
            print(f"  WARNING: {plan.context_warning}")
        for s in plan.steps:
            print(f"  compensation {s.seq} {s.action:<7} {s.ref.coord()} -- {s.reason}")
        print(f"  unchanged coordinates: {len(plan.unchanged)}")
    return 0 if op["status"] == "succeeded" else 1


def cmd_receipt_ingest(args: argparse.Namespace) -> int:
    ex = bootstrap(args.state_dir)
    result = ex.ingester.ingest_file(args.file, arrived_via_env=args.channel_env)
    if args.json:
        _print_json(result.to_dict())
    else:
        print(f"ingest {args.file}: accepted={result.accepted} reason={result.reason} "
              f"posted_env={result.posted_env_id} duplicate={result.duplicate}")
    return 0


def cmd_receipt_scan(args: argparse.Namespace) -> int:
    ex = bootstrap(args.state_dir)
    results = ex.ingester.scan_inbox(ex.layout.inbox_dir, channel_env=args.channel_env)
    if args.json:
        _print_json([r.to_dict() for r in results])
    else:
        for r in results:
            print(f"  {r.reason:<32} accepted={r.accepted} posted={r.posted_env_id}")
    return 0


def cmd_receipt_list(args: argparse.Namespace) -> int:
    ex = bootstrap(args.state_dir)
    rows = ex.ledger.list_receipts(env_id=args.env)
    if args.json:
        _print_json(rows)
    else:
        for r in rows:
            print(f"{r['received_at']:.0f} {r['receipt_id']} env={r['env_id']:<8} "
                  f"op={r['op_id']} step={r['step_id']} {r['status']:<10} "
                  f"{r['action']:<7} {r['resource_env']}/{r['resource_name']} "
                  f"src={r['source']}")
    return 0


def cmd_audit(args: argparse.Namespace) -> int:
    ex = bootstrap(args.state_dir)
    report = ex.resources.audit_against_ledger(ex.ledger)
    if args.json:
        _print_json(report.to_dict())
    else:
        print(f"Scope audit: {'OK' if report.ok else 'VIOLATIONS'}")
        for c in report.checks:
            print(f"  [{'PASS' if c.ok else 'FAIL'}] {c.name}: {c.detail}")
        for v in report.violations:
            print(f"  VIOLATION {v['check']}: {v['detail']}")
        for env_id, info in report.per_env.items():
            print(f"  {env_id:<8} present={info['present']} absent={info['absent']}")
    return 0 if report.ok else 4


def cmd_demo(args: argparse.Namespace) -> int:
    report = run_demo(args.state_dir, args.reports_dir,
                      latency_scale=args.latency_scale)
    return 0 if report["all_passed"] else 1


def cmd_benchmark(args: argparse.Namespace) -> int:
    report = run_matrix(
        repeats=args.repeats, latency_scale=args.latency_scale,
        state_root=args.state_root, reports_dir=args.reports_dir,
        report_name=args.report_name)
    print("\nBenchmark summary:")
    for topo, data in report["topologies"].items():
        a = data["aggregate"]
        print(f"  {topo:<14} drain_median={a['drain_wall_ms']['median']:>8}ms "
              f"staging_settle={a['staging_settle_ms']['median']:>8}ms "
              f"recover_median={a['recovery_wall_ms']['median']:>8}ms "
              f"audit_ok={a['audit_scope_ok']}")
    return 0 if all(v["aggregate"]["audit_scope_ok"]
                    for v in report["topologies"].values()) else 4


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    handler = getattr(args, "handler", None)
    if handler is None:
        parser.print_help()
        return 2
    try:
        return int(handler(args))
    except ExecutorError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    except FileNotFoundError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())

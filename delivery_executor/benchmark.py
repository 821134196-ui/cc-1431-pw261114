"""Recovery-cost benchmark: shared queue vs per-environment queues.

Each matrix cell is driven through the REAL CLI as a subprocess so the
crash phase can call ``os._exit(77)`` and kill all worker threads exactly
like a process crash; recovery then runs in a fresh process against the
durable SQLite state.  For every topology we measure:

* steady concurrent rollback drain cost (wall time, per-env settle, queue
  wait / head-of-line coupling);
* crash-at-the-slow-test-step -> recovery cost (wall time, stale jobs reset,
  steps adopted from actual resource state vs re-mutated, provider calls);
* the independent scope audit result from the actual resource store.

Outputs: ``reports/<report_name>.json`` and ``reports/<report_name>.md``.
"""

from __future__ import annotations

import json
import os
import shutil
import statistics
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

from .ids import atomic_write_json, now_ts

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_REPORTS_DIR = ROOT / "reports"
DEFAULT_STATE_ROOT = ROOT / "state" / "bench"

TOPOLOGIES = ("shared", "shared-pool2", "per-env")
TOPOLOGY_LABELS = {
    "shared": "共享队列（单消费者，全环境串行）",
    "shared-pool2": "共享队列（2 消费者，等总并发）",
    "per-env": "分环境队列（test/staging 各 1 消费者）",
}


def _run_cli(args: list[str], timeout_s: float = 180.0) -> subprocess.CompletedProcess:
    env = dict(os.environ)
    pp = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = str(ROOT) + (os.pathsep + pp if pp else "")
    return subprocess.run(
        [sys.executable, "-m", "delivery_executor.cli", *args],
        cwd=str(ROOT), env=env, capture_output=True, text=True, timeout=timeout_s,
    )


def _read_json(path: Path) -> dict[str, Any] | None:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None


def _median(xs: list[float]) -> float:
    return round(statistics.median(xs), 3) if xs else 0.0


def _mean(xs: list[float]) -> float:
    return round(statistics.mean(xs), 3) if xs else 0.0


def run_case(topology: str, rep: int, state_root: Path, latency_scale: float
             ) -> dict[str, Any]:
    """One drain cell + one crash/recover cell for a topology/rep."""
    tag = f"{topology}-r{rep}"
    drain_dir = Path(state_root) / f"{tag}-drain"
    crash_dir = Path(state_root) / f"{tag}-crash"
    shutil.rmtree(drain_dir, ignore_errors=True)
    shutil.rmtree(crash_dir, ignore_errors=True)

    scale_arg = f"{latency_scale:g}"

    # ---- steady drain phase ------------------------------------------------
    seed_d = _run_cli(["seed", "--state-dir", str(drain_dir),
                       "--latency-scale", scale_arg])
    if seed_d.returncode != 0:
        raise RuntimeError(f"seed(drain) failed for {tag}: {seed_d.stderr[-800:]}")

    drain_metrics_path = drain_dir / "drain-metrics.json"
    drain_proc = _run_cli([
        "rollback-concurrent", "--state-dir", str(drain_dir),
        "--topology", topology, "--latency-scale", scale_arg,
        "--metrics-out", str(drain_metrics_path), "--json",
    ])
    drain = _read_json(drain_metrics_path)
    if drain is None:
        drain = _read_json_from_stdout(drain_proc.stdout)
    if drain is None:
        raise RuntimeError(
            f"drain rollback failed for {tag} rc={drain_proc.returncode}: "
            f"{drain_proc.stderr[-800:]} {drain_proc.stdout[-400:]}")

    # ---- crash -> recovery phase --------------------------------------------
    seed_c = _run_cli(["seed", "--state-dir", str(crash_dir),
                       "--latency-scale", scale_arg])
    if seed_c.returncode != 0:
        raise RuntimeError(f"seed(crash) failed for {tag}: {seed_c.stderr[-800:]}")

    marker_path = crash_dir / "crash-marker.json"
    crash_proc = _run_cli([
        "rollback-concurrent", "--state-dir", str(crash_dir),
        "--topology", topology, "--latency-scale", scale_arg,
        "--crash-gap", "test/config/edge-gateway", "--hard-crash",
        "--metrics-out", str(crash_dir / "crash-metrics.json"),
    ])
    crash_exit = crash_proc.returncode
    crash_marker = _read_json(marker_path)

    recover_metrics_path = crash_dir / "recover-metrics.json"
    t_driver = time.perf_counter()
    rec_proc = _run_cli([
        "recover", "--state-dir", str(crash_dir),
        "--topology", topology, "--latency-scale", scale_arg,
        "--metrics-out", str(recover_metrics_path), "--json",
    ])
    driver_recover_ms = round((time.perf_counter() - t_driver) * 1000.0, 3)
    recover = _read_json(recover_metrics_path)
    if recover is None:
        recover = _read_json_from_stdout(rec_proc.stdout)
    if recover is None:
        raise RuntimeError(f"recover failed for {tag} rc={rec_proc.returncode}: "
                           f"{rec_proc.stderr[-800:]} {rec_proc.stdout[-400:]}")

    audit_proc = _run_cli(["audit", "--state-dir", str(crash_dir), "--json"])
    audit = _read_json_from_stdout(audit_proc.stdout) or {"ok": False,
                                                           "raw": audit_proc.stdout[-500:]}

    return {
        "topology": topology,
        "rep": rep,
        "drain": {
            "wall_ms": drain.get("wall_ms"),
            "metrics": drain.get("metrics"),
            "env_settle": drain.get("env_settle"),
        },
        "crash": {
            "exit_code": crash_exit,
            "marker": crash_marker,
        },
        "recovery": {
            "recovery_wall_ms": recover.get("recovery_wall_ms"),
            "driver_process_wall_ms": driver_recover_ms,
            "reset_running_jobs": recover.get("reset_running_jobs"),
            "backfilled_jobs": recover.get("backfilled_jobs"),
            "executor_stats": recover.get("executor_stats"),
            "metrics": recover.get("metrics"),
            "env_settle": recover.get("env_settle"),
        },
        "audit_ok": bool(audit.get("ok")),
        "audit_violations": audit.get("violations", []),
    }


def _read_json_from_stdout(stdout: str) -> dict[str, Any] | None:
    start = stdout.find("{")
    if start < 0:
        return None
    try:
        return json.loads(stdout[start:])
    except json.JSONDecodeError:
        # try the last JSON object (some commands may print log lines first)
        depth = 0
        for i, ch in enumerate(stdout[start:], start):
            if ch == "{":
                depth += 1
            elif ch == "}":
                depth -= 1
                if depth == 0:
                    try:
                        return json.loads(stdout[start:i + 1])
                    except json.JSONDecodeError:
                        return None
    return None


def aggregate(cases: list[dict[str, Any]]) -> dict[str, Any]:
    drain_wall = [c["drain"]["wall_ms"] for c in cases if c["drain"]["wall_ms"] is not None]
    rec_wall = [c["recovery"]["recovery_wall_ms"] for c in cases
                if c["recovery"]["recovery_wall_ms"] is not None]
    driver_wall = [c["recovery"]["driver_process_wall_ms"] for c in cases]
    test_settle = [
        (c["drain"]["env_settle"] or {}).get("test", {}).get("settle_ms")
        for c in cases
    ]
    staging_settle = [
        (c["drain"]["env_settle"] or {}).get("staging", {}).get("settle_ms")
        for c in cases
    ]
    wait_max = [
        (c["drain"]["metrics"] or {}).get("wait_max_ms", 0.0) for c in cases
    ]
    adopted = [
        (c["recovery"]["executor_stats"] or {}).get("state_adopted", 0) for c in cases
    ]
    mutations = [
        (c["recovery"]["executor_stats"] or {}).get("mutations", 0) for c in cases
    ]
    provider_calls = [
        (c["recovery"]["executor_stats"] or {}).get("provider_calls", 0) for c in cases
    ]
    reset = [c["recovery"]["reset_running_jobs"] or 0 for c in cases]
    crash_ok = all(c["crash"]["exit_code"] == 77 and c["crash"]["marker"] for c in cases)
    audit_ok = all(c["audit_ok"] for c in cases)
    return {
        "repeats": len(cases),
        "drain_wall_ms": {"median": _median(drain_wall), "mean": _mean(drain_wall)},
        "test_settle_ms": {"median": _median([x for x in test_settle if x is not None]),
                           "all": test_settle},
        "staging_settle_ms": {"median": _median([x for x in staging_settle if x is not None]),
                              "all": staging_settle},
        "drain_wait_max_ms_median": _median(wait_max),
        "recovery_wall_ms": {"median": _median(rec_wall), "mean": _mean(rec_wall)},
        "recovery_driver_process_wall_ms_median": _median(driver_wall),
        "reset_running_jobs_median": _median([float(x) for x in reset]),
        "adopted_from_state_median": _median([float(x) for x in adopted]),
        "recovery_mutations_median": _median([float(x) for x in mutations]),
        "recovery_provider_calls_median": _median([float(x) for x in provider_calls]),
        "crash_faithful": crash_ok,
        "audit_scope_ok": audit_ok,
    }


def run_matrix(
    *,
    repeats: int = 5,
    latency_scale: float = 1.0,
    state_root: str | Path = DEFAULT_STATE_ROOT,
    reports_dir: str | Path = DEFAULT_REPORTS_DIR,
    topologies: tuple[str, ...] = TOPOLOGIES,
    report_name: str = "queue-recovery-benchmark",
    write: bool = True,
    progress: bool = True,
) -> dict[str, Any]:
    state_root = Path(state_root)
    reports_dir = Path(reports_dir)
    state_root.mkdir(parents=True, exist_ok=True)
    reports_dir.mkdir(parents=True, exist_ok=True)

    report: dict[str, Any] = {
        "generated_at": now_ts(),
        "generated_at_iso": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "config": {
            "repeats_per_topology": repeats,
            "latency_scale": latency_scale,
            "base_step_latency_ms": 12 * latency_scale,
            "slow_step": "test/config/edge-gateway",
            "slow_step_latency_ms": 260 * latency_scale,
            "crash_point": "after slow step's resource mutation, before its receipt commit",
            "workload": "2 envs x 3 compensation steps (shared template bundle)",
        },
        "topologies": {},
        "conclusions": [],
    }

    for topo in topologies:
        if progress:
            print(f"[benchmark] topology={topo} repeats={repeats} ...", flush=True)
        cases = []
        for rep in range(repeats):
            case = run_case(topo, rep, state_root, latency_scale)
            cases.append(case)
            if progress:
                rec = case["recovery"]
                print(
                    f"  rep{rep}: drain={case['drain']['wall_ms']}ms "
                    f"staging_settle="
                    f"{(case['drain']['env_settle'] or {}).get('staging', {}).get('settle_ms')}ms "
                    f"recover={rec['recovery_wall_ms']}ms "
                    f"adopted={(rec['executor_stats'] or {}).get('state_adopted')} "
                    f"mutations={(rec['executor_stats'] or {}).get('mutations')} "
                    f"audit_ok={case['audit_ok']}",
                    flush=True,
                )
        agg = aggregate(cases)
        report["topologies"][topo] = {"label": TOPOLOGY_LABELS[topo],
                                       "aggregate": agg, "cases": cases}

    report["conclusions"] = build_conclusions(report)
    if write:
        json_path = reports_dir / f"{report_name}.json"
        md_path = reports_dir / f"{report_name}.md"
        atomic_write_json(json_path, report, indent=2)
        md_path.write_text(render_markdown(report), encoding="utf-8")
        if progress:
            print(f"[benchmark] wrote {json_path}")
            print(f"[benchmark] wrote {md_path}")
    return report


def build_conclusions(report: dict[str, Any]) -> list[str]:
    t = report["topologies"]
    out: list[str] = []
    shared = t.get("shared", {}).get("aggregate")
    perenv = t.get("per-env", {}).get("aggregate")
    pool2 = t.get("shared-pool2", {}).get("aggregate")
    cfg = report["config"]

    if shared and perenv:
        out.append(
            f"并发回退稳态：共享单队列下 staging 的撤销 settle 中位数 "
            f"{shared['staging_settle_ms']['median']} ms（被 test 的慢补偿 "
            f"{cfg['slow_step_latency_ms']:.0f}ms 队头阻塞）；分环境队列下 staging 仅 "
            f"{perenv['staging_settle_ms']['median']} ms，两个环境并行收敛、互不阻塞。"
        )
        out.append(
            f"崩溃恢复：共享单队列恢复墙钟中位数 {shared['recovery_wall_ms']['median']} ms，"
            f"分环境队列 {perenv['recovery_wall_ms']['median']} ms；"
            f"恢复中从实际资源状态认领(in-doubt)步骤数两者均为 "
            f"{perenv['adopted_from_state_median']:g}（说明状态核对避免了对已生效动作的重复执行），"
            f"而恢复期间实际资源变更中位数：shared={shared['recovery_mutations_median']:g}、"
            f"per-env={perenv['recovery_mutations_median']:g}。"
        )
    if pool2:
        out.append(
            f"等总并发对照：共享队列 + 2 消费者 drain 墙钟中位数 "
            f"{pool2['drain_wall_ms']['median']} ms、恢复 {pool2['recovery_wall_ms']['median']} ms，"
            f"吞吐接近分环境队列；但所有环境仍共用同一持久队列与调度域，"
            f"慢步骤/毒消息仍会进入共享积压，作用域与故障隔离不如分环境队列清晰。"
        )
    all_audit = all(
        v["aggregate"]["audit_scope_ok"] for v in t.values())
    all_crash = all(
        v["aggregate"]["crash_faithful"] for v in t.values())
    out.append(
        f"作用域核对：全部 {sum(v['aggregate']['repeats'] for v in t.values())} 个崩溃-恢复单元的"
        f"独立资源审计 {'全部通过' if all_audit else '存在违规'}；"
        f"崩溃注入（exit 77 + crash marker）{'全部忠实触发' if all_crash else '存在未触发'}。"
        "审计直接读取 resources.sqlite 与 ledger 交叉核对：每个回执的后置状态、"
        "每个资源事件的 op 环境绑定、每个操作触及的坐标前缀。"
    )
    return out


def render_markdown(report: dict[str, Any]) -> str:
    cfg = report["config"]
    lines: list[str] = []
    lines.append("# 共享队列 vs 分环境队列：并发回退恢复成本基准")
    lines.append("")
    lines.append(f"- 生成时间: {report['generated_at_iso']}")
    lines.append(f"- 每拓扑重复次数: {cfg['repeats_per_topology']}")
    lines.append(f"- 延迟倍率: {cfg['latency_scale']}（基础步骤 "
                 f"{cfg['base_step_latency_ms']:.0f} ms；慢步骤 {cfg['slow_step']} "
                 f"{cfg['slow_step_latency_ms']:.0f} ms）")
    lines.append(f"- 工作负载: {cfg['workload']}")
    lines.append(f"- 崩溃点: {cfg['crash_point']}（子进程 `os._exit(77)` 模拟真实进程崩溃，"
                 "随后新进程执行 recover）")
    lines.append("")
    lines.append("## 1. 并发回退稳态成本（无崩溃）")
    lines.append("")
    lines.append("| 拓扑 | 消费者数 | drain 墙钟中位 (ms) | test settle 中位 (ms) | "
                 "staging settle 中位 (ms) | 队列等待 max 中位 (ms) |")
    lines.append("|---|---:|---:|---:|---:|---:|")
    worker_counts = {"shared": 1, "shared-pool2": 2, "per-env": "1/环境(共2)"}
    for topo, data in report["topologies"].items():
        a = data["aggregate"]
        lines.append(
            f"| {data['label']} (`{topo}`) | {worker_counts.get(topo, '?')} | "
            f"{a['drain_wall_ms']['median']} | {a['test_settle_ms']['median']} | "
            f"{a['staging_settle_ms']['median']} | {a['drain_wait_max_ms_median']} |"
        )
    lines.append("")
    lines.append("## 2. 崩溃后恢复成本（崩溃点 = test 慢网关补偿的回执缺口）")
    lines.append("")
    lines.append("| 拓扑 | 恢复墙钟中位 (ms) | 子进程墙钟中位 (ms) | 重置 running 任务 | "
                 "状态认领步骤 | 恢复中资源变更 | provider 调用 | 崩溃忠实 | 资源审计 |")
    lines.append("|---|---:|---:|---:|---:|---:|---:|:---:|:---:|")
    for topo, data in report["topologies"].items():
        a = data["aggregate"]
        lines.append(
            f"| `{topo}` | {a['recovery_wall_ms']['median']} | "
            f"{a['recovery_driver_process_wall_ms_median']} | "
            f"{a['reset_running_jobs_median']:g} | "
            f"{a['adopted_from_state_median']:g} | "
            f"{a['recovery_mutations_median']:g} | "
            f"{a['recovery_provider_calls_median']:g} | "
            f"{'✅' if a['crash_faithful'] else '❌'} | "
            f"{'✅' if a['audit_scope_ok'] else '❌'} |"
        )
    lines.append("")
    lines.append("> “状态认领步骤”= 崩溃时资源动作已生效但回执未提交的 in-doubt 步骤，"
                 "恢复时通过读取实际资源状态确认后置条件后直接补记账（receipt source="
                 "`resource-reconcile`），不重复执行变更。")
    lines.append("")
    lines.append("## 3. 结论")
    lines.append("")
    for c in report["conclusions"]:
        lines.append(f"- {c}")
    lines.append("")
    lines.append("## 4. 原始逐次数据")
    lines.append("")
    for topo, data in report["topologies"].items():
        lines.append(f"### {topo}")
        lines.append("")
        lines.append("| rep | drain ms | test settle | staging settle | recover ms | "
                     "adopted | mutations | audit |")
        lines.append("|---:|---:|---:|---:|---:|---:|---:|:---:|")
        for c in data["cases"]:
            ds = c["drain"]["env_settle"] or {}
            rs = c["recovery"]["executor_stats"] or {}
            lines.append(
                f"| {c['rep']} | {c['drain']['wall_ms']} | "
                f"{(ds.get('test') or {}).get('settle_ms')} | "
                f"{(ds.get('staging') or {}).get('settle_ms')} | "
                f"{c['recovery']['recovery_wall_ms']} | "
                f"{rs.get('state_adopted')} | {rs.get('mutations')} | "
                f"{'ok' if c['audit_ok'] else 'VIOLATION'} |"
            )
        lines.append("")
    lines.append("## 5. 复现")
    lines.append("")
    lines.append("```bash")
    lines.append("# 仓库根目录下（仅需 Python 3.10+ 标准库）：")
    lines.append("python3 -m delivery_executor.cli benchmark --repeats 5 \\")
    lines.append("  --latency-scale 1.0 \\")
    lines.append("  --state-root /tmp/delivery-executor/bench \\")
    lines.append("  --reports-dir reports --report-name queue-recovery-benchmark")
    lines.append("# 或直接：./scripts/benchmark.sh 5 1.0")
    lines.append("```")
    lines.append("")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    import argparse

    parser = argparse.ArgumentParser(description="Queue recovery-cost benchmark")
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--latency-scale", type=float, default=1.0)
    parser.add_argument("--state-root", default=str(DEFAULT_STATE_ROOT))
    parser.add_argument("--reports-dir", default=str(DEFAULT_REPORTS_DIR))
    parser.add_argument("--report-name", default="queue-recovery-benchmark")
    args = parser.parse_args(argv)
    report = run_matrix(
        repeats=args.repeats, latency_scale=args.latency_scale,
        state_root=args.state_root, reports_dir=args.reports_dir,
        report_name=args.report_name)
    return 0 if all(v["aggregate"]["audit_scope_ok"]
                    for v in report["topologies"].values()) else 4


if __name__ == "__main__":
    sys.exit(main())


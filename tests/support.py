"""Shared test helpers: isolated temp state directories and CLI runner."""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from delivery_executor.config import load_bundle  # noqa: E402
from delivery_executor.executor import bootstrap  # noqa: E402

#: Tests run with all simulated provider sleeps neutralized; durability costs
#: (real SQLite commits) remain, which is what we want to exercise.
NO_SLEEP = lambda _seconds: None  # noqa: E731


class TempState:
    def __init__(self, *, scale: float = 0.0, sleeper=NO_SLEEP):
        self.path = Path(tempfile.mkdtemp(prefix="de-test-", dir="/tmp"))
        self.ex = bootstrap(self.path, latency_scale=scale, sleeper=sleeper)

    def seed(self, bundle_dir: str | Path | None = None,
             envs: tuple[str, ...] = ("test", "staging")) -> dict[str, Any]:
        bundle = load_bundle(bundle_dir)
        deploys = {}
        for env_id in envs:
            op = self.ex.deploy(env_id, bundle)
            deploys[env_id] = op
        return {"bundle": bundle, "deploys": deploys}

    def close(self) -> None:
        for store in (self.ex.ledger, self.ex.resources):
            try:
                store.close()
            except Exception:
                pass

    def cleanup(self) -> None:
        self.close()
        shutil.rmtree(self.path, ignore_errors=True)


def run_cli(*args: str, state_dir: str | Path | None = None,
            timeout: float = 180.0) -> subprocess.CompletedProcess:
    """Run the CLI as a real subprocess against the repo source."""
    env = dict(os.environ)
    pp = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = str(ROOT) + (os.pathsep + pp if pp else "")
    cmd = [sys.executable, "-m", "delivery_executor.cli", *args]
    return subprocess.run(
        cmd, cwd=str(ROOT), env=env, capture_output=True, text=True, timeout=timeout)


def run_cli_json(*args: str, state_dir: str | Path | None = None) -> dict[str, Any]:
    proc = run_cli(*args, "--json")
    if proc.returncode not in (0, 4):  # 4 = audit violations (still JSON)
        raise AssertionError(
            f"CLI {' '.join(args)} failed rc={proc.returncode}\n"
            f"STDOUT:{proc.stdout[-1200:]}\nSTDERR:{proc.stderr[-1200:]}")
    start = proc.stdout.find("{")
    import json
    return json.loads(proc.stdout[start:])

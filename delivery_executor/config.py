"""State-directory layout and shared template bundle loading/rendering."""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

from .ids import sha256_text
from .model import ENVIRONMENTS, env_spec

PACKAGE_ROOT = Path(__file__).resolve().parent
DEFAULT_BUNDLE_DIR = PACKAGE_ROOT / "templates" / "bundle-2026.11"

#: Extra render parameters per environment (beyond ENVIRONMENTS).
ENV_RENDER_PARAMS: dict[str, dict[str, str]] = {
    "test": {
        "REPLICAS": "1",
        "WORKER_CONCURRENCY": "2",
        "FLAG_NEW_CHECKOUT": "false",
        "FLAG_SHARED_QUEUE": "true",
    },
    "staging": {
        "REPLICAS": "2",
        "WORKER_CONCURRENCY": "4",
        "FLAG_NEW_CHECKOUT": "true",
        "FLAG_SHARED_QUEUE": "true",
    },
}

_PLACEHOLDER = re.compile(r"\{\{\s*([A-Z0-9_]+)\s*\}\}")


class StateLayout:
    """All paths inside a local executor state directory."""

    def __init__(self, state_dir: str | Path):
        self.root = Path(state_dir)
        self.ledger_db = self.root / "ledger.sqlite"
        self.resources_db = self.root / "resources.sqlite"
        self.key_file = self.root / "keys" / "receipt.key"
        self.identity_file = self.root / "environment-identity.json"
        self.backups_dir = self.root / "backups"
        self.inbox_dir = self.root / "inbox"
        self.inbox_processed_dir = self.inbox_dir / "processed"
        self.quarantine_dir = self.root / "quarantine"
        self.outbox_dir = self.root / "outbox"
        self.runs_dir = self.root / "runs"

    def ensure(self) -> "StateLayout":
        for p in (
            self.root,
            self.key_file.parent,
            self.backups_dir,
            self.inbox_processed_dir,
            self.quarantine_dir,
            self.outbox_dir,
            self.runs_dir,
        ):
            p.mkdir(parents=True, exist_ok=True)
        return self


def load_bundle(bundle_dir: str | Path | None = None) -> dict[str, Any]:
    """Load and validate a template bundle manifest."""
    directory = Path(bundle_dir) if bundle_dir else DEFAULT_BUNDLE_DIR
    manifest_path = directory / "bundle.json"
    if not manifest_path.is_file():
        raise FileNotFoundError(f"bundle manifest not found: {manifest_path}")
    bundle = json.loads(manifest_path.read_text(encoding="utf-8"))
    for tpl in bundle.get("templates", []):
        tpl_path = directory / tpl["template_file"]
        if not tpl_path.is_file():
            raise FileNotFoundError(f"template file missing: {tpl_path}")
    bundle["_dir"] = str(directory)
    return bundle


def render_template(template_text: str, env_id: str, env_uuid: str,
                    bundle: dict[str, Any]) -> str:
    """Render ``{{PLACEHOLDER}}`` tokens with environment + bundle params."""
    spec = env_spec(env_id)
    params: dict[str, str] = {
        "ENV_ID": spec["env_id"],
        "ENV_DISPLAY": spec["display_name"],
        "ENV_SHORT": spec["env_short"],
        "ENV_DOMAIN": spec["domain"],
        "ENV_UUID_PREFIX": env_uuid[:8],
        "CLUSTER": bundle.get("shared_params", {}).get("cluster", ""),
        "TEMPLATE_REVISION": bundle.get("shared_params", {}).get("template_revision", ""),
        "BUNDLE_VERSION": bundle.get("bundle_version", ""),
        "LOG_LEVEL": bundle.get("shared_params", {}).get("log_level", "info"),
    }
    params.update(ENV_RENDER_PARAMS.get(env_id, {}))

    missing: list[str] = []

    def _replace(match: re.Match) -> str:
        key = match.group(1)
        if key not in params:
            missing.append(key)
            return match.group(0)
        return params[key]

    rendered = _PLACEHOLDER.sub(_replace, template_text)
    if missing:
        raise ValueError(f"unresolved template placeholders {sorted(set(missing))} for env={env_id}")
    return rendered


def render_bundle(bundle: dict[str, Any], env_id: str, env_uuid: str) -> list[dict[str, Any]]:
    """Render every template in the bundle for one environment.

    Returns a list of desired resources: ``{key, kind, name, content, sha256}``.
    The resource ``name`` is the shared logical name (identical across envs);
    the environment is carried by the coordinate namespace, not the name.
    """
    directory = Path(bundle["_dir"])
    out: list[dict[str, Any]] = []
    for tpl in bundle["templates"]:
        text = (directory / tpl["template_file"]).read_text(encoding="utf-8")
        content = render_template(text, env_id, env_uuid, bundle)
        out.append(
            {
                "key": tpl["key"],
                "kind": tpl["kind"],
                "name": tpl["name"],
                "content": content,
                "sha256": sha256_text(content),
                "template_file": tpl["template_file"],
            }
        )
    return out

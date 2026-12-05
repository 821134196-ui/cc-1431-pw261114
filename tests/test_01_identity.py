"""Environment identity persistence and shared-template name scoping."""

import json
import unittest
from pathlib import Path

from tests.support import TempState
from delivery_executor.config import load_bundle, render_bundle
from delivery_executor.executor import open_executor
from delivery_executor.model import ENV_IDS, ResourceRef


class TestEnvironmentIdentity(unittest.TestCase):
    def setUp(self):
        self.ts = TempState()

    def tearDown(self):
        self.ts.cleanup()

    def test_two_envs_have_distinct_persistent_uuids(self):
        envs = {e["env_id"]: e for e in self.ts.ex.ledger.list_environments()}
        self.assertEqual(set(envs), set(ENV_IDS))
        self.assertNotEqual(envs["test"]["env_uuid"], envs["staging"]["env_uuid"])
        for env_id in ENV_IDS:
            self.assertTrue(envs[env_id]["fingerprint"].startswith(f"envfp:{env_id}:"))
        identity_file = Path(self.ts.path) / "environment-identity.json"
        self.assertTrue(identity_file.is_file())
        data = json.loads(identity_file.read_text(encoding="utf-8"))
        file_uuids = {e["env_id"]: e["env_uuid"] for e in data["environments"]}
        self.assertEqual(file_uuids["test"], envs["test"]["env_uuid"])
        self.assertEqual(file_uuids["staging"], envs["staging"]["env_uuid"])

    def test_identity_survives_reopen(self):
        before = {e["env_id"]: e["env_uuid"]
                  for e in self.ts.ex.ledger.list_environments()}
        self.ts.close()
        ex2 = open_executor(self.ts.path)
        after = {e["env_id"]: e["env_uuid"] for e in ex2.ledger.list_environments()}
        self.assertEqual(before, after)
        ex2.ledger.close()
        ex2.resources.close()

    def test_shared_bundle_renders_same_names_different_env_content(self):
        bundle = load_bundle()
        rendered = {}
        for env_id in ENV_IDS:
            env = self.ts.ex.require_env(env_id)
            rendered[env_id] = render_bundle(bundle, env_id, env["env_uuid"])
        names_test = [(r["kind"], r["name"]) for r in rendered["test"]]
        names_stg = [(r["kind"], r["name"]) for r in rendered["staging"]]
        # Same template bundle -> identical logical resource names in both envs.
        self.assertEqual(names_test, names_stg)
        self.assertEqual([n for _, n in names_test],
                         ["edge-gateway", "background-worker", "feature-flags"])
        # But rendered content is environment-specific (similar instance labels).
        for rt, rs in zip(rendered["test"], rendered["staging"]):
            self.assertNotEqual(rt["sha256"], rs["sha256"])
            self.assertTrue(
                "namespace: test" in rt["content"]
                or '"namespace": "test"' in rt["content"],
                rt["content"][:200])
            self.assertIn("cfg-edge-gateway-t",
                          rendered["test"][0]["content"])
            self.assertIn("cfg-edge-gateway-stg",
                          rendered["staging"][0]["content"])

    def test_resource_coordinates_are_env_scoped(self):
        self.ts.seed()
        for name in ("edge-gateway", "background-worker", "feature-flags"):
            rt = ResourceRef("test", "config", name)
            rs = ResourceRef("staging", "config", name)
            self.assertIsNotNone(self.ts.ex.resources.get_row(rt))
            self.assertIsNotNone(self.ts.ex.resources.get_row(rs))
            self.assertNotEqual(rt.key(), rs.key())
            self.assertEqual(rt.coord(), f"test/config/{name}")
            self.assertEqual(rs.coord(), f"staging/config/{name}")
        # Exactly six live resource rows, three per namespace.
        rows = self.ts.ex.resources.all_events()  # events exist
        self.assertTrue(rows)
        test_coords = self.ts.ex.resources.list_coordinates("test")
        stg_coords = self.ts.ex.resources.list_coordinates("staging")
        self.assertEqual(len(test_coords), 3)
        self.assertEqual(len(stg_coords), 3)

    def test_unknown_environment_rejected(self):
        with self.assertRaises(Exception):
            self.ts.ex.require_env("production")


if __name__ == "__main__":
    unittest.main()

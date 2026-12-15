#!/usr/bin/env python3
"""Exercise team_patch.py startup with real Git and no agent profiles."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

LAUNCHER = Path(__file__).with_name("team_patch.py")

class PlanPreflightTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.repo = self.root / "source"
        self.repo.mkdir()
        self.git = shutil.which("git")
        self.env = {**os.environ, "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_NOSYSTEM": "1"}
        self.git_call("init", "--quiet")
        (self.repo / "demo.txt").write_text("demo\n")
        (self.repo / "subdir").mkdir()
        (self.repo / "subdir" / "bye.sh").write_text("#!/bin/sh\n")
        (self.repo / "subdir" / "bye.sh").chmod(0o755)
        (self.repo / "link").symlink_to("demo.txt")
        self.git_call("add", ".")
        self.git_call("-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid",
                      "commit", "--quiet", "-m", "Baseline")
        self.output = self.root / "output"
        self.marker = self.root / "started"
        stub = self.root / "stub"
        stub.write_text('#!/bin/sh\nprintf "started\\n" > "$PATCH_TEST_MARKER"\nexit 99\n')
        stub.chmod(0o700)
        self.env["PATCH_TEST_MARKER"] = str(self.marker)
        self.config = {
            "repo": str(self.repo), "output": str(self.output), "git": self.git,
            "acp2acp": str(stub),
            "check": {"command": str(stub), "approved_in_isolated_environment": True},
            "peers": {"pi": {"command": str(stub)}, "codex": {"command": str(stub)}},
            "tasks": [
                {"lead": "codex", "brief": "A first change", "allowed_files": ["demo.txt"]},
                {"lead": "pi", "brief": "Another change", "allowed_files": ["subdir/bye.sh"]},
            ],
        }

    def git_call(self, *args):
        return subprocess.check_output([self.git, *args], cwd=self.repo, env=self.env, text=True).strip()

    def launch(self, *args):
        path = self.root / "team.json"
        path.write_text(json.dumps(self.config))
        return subprocess.run([sys.executable, str(LAUNCHER), str(path), *args],
                              env=self.env, capture_output=True, text=True, timeout=10)

    def assert_rejected_before_start(self, message):
        for flags in [("--check",), ()]:
            with self.subTest(flags=flags):
                result = self.launch(*flags)
                self.assertEqual(result.returncode, 2, (result.stdout, result.stderr))
                self.assertIn(message, result.stderr)
                self.assertFalse(self.output.exists())
                self.assertFalse(self.marker.exists())

    def test_missing_second_file_is_rejected_before_any_task(self):
        self.config["tasks"][1]["allowed_files"] = ["missing.txt"]
        self.assert_rejected_before_start("task 2: allowlisted file must be a normal tracked file: missing.txt")

    def test_empty_plan_is_rejected(self):
        self.config["tasks"] = []
        self.assert_rejected_before_start("configure at least one task")

    def test_only_regular_files_in_head_are_eligible(self):
        (self.repo / "staged.txt").write_text("staged only\n")
        self.git_call("add", "staged.txt")
        for path in ["staged.txt", "subdir", "link"]:
            with self.subTest(path=path):
                self.config["tasks"][1]["allowed_files"] = [path]
                self.assert_rejected_before_start(f"task 2: allowlisted file must be a normal tracked file: {path}")

    def test_second_task_bad_ttl_is_rejected_before_any_task(self):
        self.config["tasks"][1]["ttl_seconds"] = 59
        self.assert_rejected_before_start("task 2: ttl_seconds")

    def test_valid_plan_checks_both_tasks_without_starting(self):
        result = self.launch("--check")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("Validated 2 task(s) at " + self.git_call("rev-parse", "HEAD"), result.stdout)
        self.assertIn("provider login not verified", result.stdout)
        self.assertFalse(self.output.exists())
        self.assertFalse(self.marker.exists())

if __name__ == "__main__":
    unittest.main()

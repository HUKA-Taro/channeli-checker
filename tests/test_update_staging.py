"""Release validation and staging tests for the self-updating runtime."""

import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import runtime_control
import runtime_supervisor


CURRENT = "1" * 40
TARGET = "2" * 40
TAG = "v1.1.12"
REQUIRED = (
    "run_homelab.py", "runtime_supervisor.py", "runtime_control.py",
    "run_local.py", "bootstrap_updater.py", "requirements.txt",
)


class UpdateStagingTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.runtime = self.root / "state"
        self.source = self.root / "checkout"
        self.candidate = self.runtime / "releases" / TARGET
        self.runtime.mkdir()
        self.source.mkdir()
        self.patches = [patch.object(runtime_control, "RUNTIME", self.runtime)]
        self.patches[0].start()
        self.bootstrap_bytes = b"# fixed bootstrap\nVALUE = 1\n"
        (self.source / "run_homelab.py").write_bytes(self.bootstrap_bytes)
        runtime_supervisor.write_json("runtime.json", {"version": "v1.1.11"})
        self.release = {"tag_name": TAG, "draft": False, "prerelease": False}
        self.git_calls = []

        def git(*args, cwd=None):
            self.git_calls.append(args)
            if args[0] == "fetch":
                return ""
            if args[0] == "rev-parse":
                return TARGET
            if args[0] == "merge-base":
                if args[1] == CURRENT and args[2] == TARGET:
                    return CURRENT
                if args[1] == TARGET and args[2] == "refs/remotes/checker-updater/main":
                    return TARGET
            if args[0:2] == ("worktree", "add"):
                self.candidate.mkdir(parents=True, exist_ok=True)
                for filename in REQUIRED:
                    contents = self.bootstrap_bytes if filename == "run_homelab.py" else b"VALUE = 1\n"
                    (self.candidate / filename).write_bytes(contents)
                return ""
            raise AssertionError(f"Unexpected git call: {args}")

        self.git = git
        self.patches.extend([
            patch.object(runtime_supervisor, "RUNTIME", self.runtime),
            patch.object(runtime_supervisor, "ROOT", self.source),
            patch.object(runtime_supervisor, "SOURCE", self.source),
            patch.object(runtime_supervisor, "BOOTSTRAP", self.source),
            patch.object(runtime_supervisor, "bootstrap_metadata", return_value={
                "version": "v1.1.11", "commit": CURRENT[:12],
            }),
            patch.object(runtime_supervisor, "git", side_effect=git),
            patch.object(runtime_supervisor, "python_for", return_value=Path("/fake/python")),
            patch.object(runtime_supervisor.subprocess, "run"),
            patch.object(runtime_supervisor, "audit_event"),
            patch.object(runtime_supervisor, "urlopen", return_value=io.BytesIO(json.dumps(self.release).encode())),
        ])
        for item in self.patches[1:]:
            item.start()

    def tearDown(self):
        for item in reversed(self.patches):
            item.stop()
        self.temp.cleanup()

    def test_valid_forward_release_stages_runtime_only(self):
        result = runtime_supervisor.stage_update(CURRENT)
        self.assertEqual(runtime_supervisor.read_json("runtime-validation.json")["candidate"],
                         str(self.candidate.resolve()))

        self.assertEqual(result, {"mode": "runtime", "path": str(self.candidate.resolve())})
        active = runtime_supervisor.read_json("active-release.json")
        self.assertEqual(active["path"], str(self.candidate.resolve()))
        self.assertEqual(active["previous"], str(self.source))
        status = runtime_supervisor.read_json("update-status.json")
        self.assertEqual(status["state"], "starting")
        self.assertFalse(status["bootstrap_changed"])
        self.assertTrue(any(call[0:2] == ("worktree", "add") for call in self.git_calls))

    def test_bootstrap_change_is_queued_for_the_transactional_handoff(self):
        original_git = self.git

        def changed_bootstrap(*args, cwd=None):
            result = original_git(*args, cwd=cwd)
            if args[0:2] == ("worktree", "add"):
                (self.candidate / "run_homelab.py").write_bytes(b"# changed bootstrap\nVALUE = 2\n")
            return result

        with patch.object(runtime_supervisor, "git", side_effect=changed_bootstrap):
            result = runtime_supervisor.stage_update(CURRENT, trigger="remote_request", request_id="req-1")

        self.assertEqual(result, {"mode": "bootstrap", "path": str(self.candidate.resolve())})
        pending = runtime_supervisor.read_json("pending-bootstrap-update.json")
        self.assertEqual(pending["request_id"], "req-1")
        self.assertEqual(pending["version"], TAG)
        self.assertTrue(runtime_supervisor.read_json("update-status.json")["bootstrap_changed"])
        self.assertFalse(runtime_supervisor.read_json("active-release.json"))

    def test_rejected_release_is_not_staged_again(self):
        runtime_supervisor.write_json("rejected-release.json", {"path": str(self.candidate.resolve())})

        with self.assertRaisesRegex(ValueError, "previously failed startup"):
            runtime_supervisor.stage_update(CURRENT)
        self.assertFalse(any(call[0:2] == ("worktree", "add") for call in self.git_calls))

    def test_non_stable_release_metadata_is_rejected_before_git_fetch(self):
        for release in (
            {"tag_name": "v1.1.12-rc.1", "draft": False, "prerelease": False},
            {"tag_name": TAG, "draft": True, "prerelease": False},
            {"tag_name": TAG, "draft": False, "prerelease": True},
        ):
            with self.subTest(release=release), patch.object(
                runtime_supervisor, "urlopen", return_value=io.BytesIO(json.dumps(release).encode()),
            ):
                with self.assertRaises(ValueError):
                    runtime_supervisor.stage_update(CURRENT)
        self.assertFalse(self.git_calls)

    def test_release_that_is_not_forward_from_current_is_rejected(self):
        def divergent_git(*args, cwd=None):
            if args[0] == "fetch":
                return ""
            if args[0] == "rev-parse":
                return TARGET
            if args[0] == "merge-base":
                return "older-common-ancestor"
            raise AssertionError(f"Unexpected git call: {args}")

        with patch.object(runtime_supervisor, "git", side_effect=divergent_git):
            with self.assertRaisesRegex(ValueError, "forward update"):
                runtime_supervisor.stage_update(CURRENT)
        self.assertFalse(self.candidate.exists())

    def test_invalid_candidate_python_is_rejected_before_switching_runtime(self):
        original_git = self.git

        def invalid_source(*args, cwd=None):
            result = original_git(*args, cwd=cwd)
            if args[0:2] == ("worktree", "add"):
                (self.candidate / "broken.py").write_text("def incomplete(:\n", encoding="utf-8")
            return result

        with patch.object(runtime_supervisor, "git", side_effect=invalid_source):
            with self.assertRaises(SyntaxError):
                runtime_supervisor.stage_update(CURRENT)
        self.assertFalse(runtime_supervisor.read_json("active-release.json"))

    def test_dependency_check_failure_does_not_select_candidate(self):
        with patch.object(runtime_supervisor.subprocess, "run", side_effect=RuntimeError("pip check failed")):
            with self.assertRaisesRegex(RuntimeError, "pip check failed"):
                runtime_supervisor.stage_update(CURRENT)
        self.assertFalse(runtime_supervisor.read_json("active-release.json"))


if __name__ == "__main__":
    unittest.main()

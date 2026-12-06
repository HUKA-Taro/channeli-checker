"""Failure-code coverage for the installed bootstrap handoff paths."""

import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from tests.test_runtime import load_bootstrap, load_bootstrap_updater


class CandidateProcess:
    def __init__(self, returncode=None):
        self.pid = 12345
        self.returncode = returncode

    def poll(self):
        return self.returncode

    def terminate(self):
        self.returncode = -15

    def wait(self, timeout=None):
        return self.returncode

    def kill(self):
        self.returncode = -9


@unittest.skipUnless(os.name == "posix", "Bootstrap handoff requires Linux file permission semantics")
class BootstrapErrorCodeTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.runtime = self.root / "state"
        self.source = self.root / "installed"
        self.candidate = self.runtime / "releases" / "candidate"
        self.runtime.mkdir()
        self.source.mkdir()
        self.candidate.mkdir(parents=True)
        (self.source / "run_homelab.py").write_text("# installed\n", encoding="utf-8")
        (self.candidate / "run_homelab.py").write_text("# candidate\n", encoding="utf-8")
        (self.candidate / "bootstrap_updater.py").write_text("# helper\n", encoding="utf-8")
        self.key = self.root / "firebase-key.json"
        self.key.write_text("{}", encoding="utf-8")
        self.key.chmod(0o600)
        self.pending = {
            "candidate": str(self.candidate),
            "previous_runtime": str(self.source),
            "previous_bootstrap": str(self.source),
            "version": "v1.1.12",
            "commit": "a" * 40,
            "request_id": "ci-request",
        }

    def tearDown(self):
        self.temp.cleanup()

    def run_updater(self, updater, *, popen, pending=None, stop=False, timeout=900):
        if pending is not None:
            (self.runtime / "pending-bootstrap-update.json").write_text(
                json.dumps(pending), encoding="utf-8",
            )
        with (
            patch.object(updater, "RUNTIME", self.runtime),
            patch.object(updater, "SOURCE_ROOT", self.source),
            patch.object(updater.sys, "argv", ["bootstrap_updater", "--key", str(self.key)]),
            patch.object(updater.signal, "signal"),
            patch.object(updater.logging, "basicConfig"),
            patch.object(updater.subprocess, "Popen", side_effect=popen),
            patch.object(updater, "STARTUP_TIMEOUT_SECONDS", timeout),
            patch.object(updater, "polling_interval", return_value=-600 if timeout == 0 else 5),
            patch.object(updater, "STOP", stop),
        ):
            return updater.main()

    def status(self):
        return json.loads((self.runtime / "update-status.json").read_text(encoding="utf-8"))

    def test_invalid_pending_request_reports_code_and_stops_before_spawn(self):
        updater = load_bootstrap_updater()

        result = self.run_updater(updater, popen=lambda *_args, **_kwargs: self.fail("must not spawn"), pending={})

        self.assertEqual(result, 1)
        self.assertEqual(self.status()["error_code"], "INVALID_UPDATE_REQUEST")

    def test_candidate_process_exit_reports_candidate_exited(self):
        updater = load_bootstrap_updater()

        result = self.run_updater(
            updater, popen=lambda *_args, **_kwargs: CandidateProcess(returncode=9),
            pending=self.pending,
        )

        self.assertEqual(result, 1)
        self.assertEqual(self.status()["error_code"], "CANDIDATE_EXITED")

    def test_interrupted_candidate_reports_update_interrupted(self):
        updater = load_bootstrap_updater()

        result = self.run_updater(
            updater, popen=lambda *_args, **_kwargs: CandidateProcess(),
            pending=self.pending, stop=True,
        )

        self.assertEqual(result, 1)
        self.assertEqual(self.status()["error_code"], "UPDATE_INTERRUPTED")

    def test_unexpected_helper_exception_reports_update_helper_error(self):
        updater = load_bootstrap_updater()

        result = self.run_updater(
            updater, popen=lambda *_args, **_kwargs: (_ for _ in ()).throw(OSError("spawn failed")),
            pending=self.pending,
        )

        self.assertEqual(result, 1)
        self.assertEqual(self.status()["error_code"], "UPDATE_HELPER_ERROR")

    def test_expired_candidate_deadline_reports_health_timeout(self):
        updater = load_bootstrap_updater()

        result = self.run_updater(
            updater, popen=lambda *_args, **_kwargs: CandidateProcess(),
            pending=self.pending, timeout=0,
        )

        self.assertEqual(result, 1)
        self.assertEqual(self.status()["error_code"], "CANDIDATE_HEALTH_TIMEOUT")

    def test_bootstrap_transition_fallback_reports_helper_failed(self):
        bootstrap = load_bootstrap()
        candidate = self.root / "failed-release"
        candidate.mkdir()
        (self.runtime / "pending-bootstrap-update.json").write_text(json.dumps({
            "candidate": str(candidate),
            "previous_runtime": str(self.source),
            "previous_bootstrap": str(self.source),
            "version": "v1.1.12",
        }), encoding="utf-8")

        with patch.object(bootstrap, "RUNTIME", self.runtime):
            bootstrap.rollback_bootstrap_transition(candidate, "helper exited unexpectedly")

        self.assertEqual(self.status()["error_code"], "UPDATE_HELPER_FAILED")


if __name__ == "__main__":
    unittest.main()

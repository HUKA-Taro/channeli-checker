"""Regression coverage for the fixed launcher Docker actually restarts."""
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from tests.test_runtime import load_bootstrap_updater, load_bootstrap


class InstalledBootstrapTests(unittest.TestCase):
    @unittest.skipUnless(os.name == "posix", "Requires real Linux process and file permission behavior")
    def test_linux_handoff_promotes_then_stops_candidate_for_docker_restart(self):
        import json
        updater = load_bootstrap_updater()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            state, installed = root / "state", root / "installed"
            candidate = state / "releases" / "candidate"
            installed.mkdir()
            candidate.mkdir(parents=True)
            key = root / "key.json"
            key.write_text("{}")
            key.chmod(0o600)
            old = "# previous bootstrap\n"
            (installed / "run_homelab.py").write_text(old)
            candidate_code = (
                "import time\n"
                "def configure_bootstrap_logging(): pass\n"
                "if __name__ == '__main__': time.sleep(120)\n"
            )
            (candidate / "run_homelab.py").write_text(candidate_code)
            (candidate / "bootstrap_updater.py").write_text("# helper\n")
            (state / "pending-bootstrap-update.json").write_text(json.dumps({
                "candidate": str(candidate), "previous_runtime": str(installed),
                "previous_bootstrap": str(installed), "version": "v1.1.7", "commit": "a" * 40,
            }))
            processes = []
            popen = subprocess.Popen

            def launch(*args, **kwargs):
                process = popen(*args, **kwargs)
                processes.append(process)
                return process

            try:
                with (patch.object(updater, "RUNTIME", state),
                      patch.object(updater, "SOURCE_ROOT", installed),
                      patch.object(updater.sys, "argv", ["updater", "--key", str(key)]),
                      patch.object(updater.signal, "signal"),
                      patch.object(updater.logging, "basicConfig"),
                      patch.object(updater.subprocess, "Popen", side_effect=launch),
                      patch.object(updater, "candidate_is_healthy", return_value=True),
                      patch.object(updater.CandidateObservation, "observe", return_value=True),
                      patch.object(updater.time, "monotonic", side_effect=[0, 0, 0, 31, 31]),
                      patch.object(updater.time, "sleep")):
                    self.assertEqual(updater.main(), 0)
                self.assertIsNotNone(processes[0].poll())
                self.assertEqual((installed / "run_homelab.py").read_text(), candidate_code)
                self.assertEqual((state / "bootstrap-backup.py").read_text(), old)
                self.assertEqual(len(list(state.glob("bootstrap-backup.py"))), 1)
            finally:
                for process in processes:
                    if process.poll() is None:
                        process.kill()
                    process.wait()

    def test_installed_launcher_starts_without_matching_runtime_modules(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = Path(__file__).resolve().parents[1] / "run_homelab.py"
            target = root / "run_homelab.py"
            target.write_bytes(source.read_bytes())
            (root / "runtime_control.py").write_text("raise ImportError('old runtime module')\n")
            script = (
                "import sys,types,runpy,logging; "
                "sys.modules['fcntl']=types.SimpleNamespace(); "
                "sys.path.insert(0,sys.argv[2]); "
                "m=runpy.run_path(sys.argv[1]); "
                "m['configure_bootstrap_logging'](); "
                "logging.warning('installed bootstrap ready'); logging.shutdown()"
            )
            environment = {**os.environ, "CHECKER_RUNTIME_DIR": str(root / "state")}
            subprocess.run([sys.executable, "-c", script, str(target), str(root)],
                           cwd=root, env=environment, check=True, timeout=30,
                           capture_output=True, text=True)
            log = (root / "state" / "bootstrap.log").read_text()
            self.assertIn(" IST WARNING installed bootstrap ready", log)

    @unittest.skipUnless(os.name == "posix", "Bootstrap file replacement uses Linux path semantics")
    def test_failed_installed_startup_restores_old_launcher(self):
        updater = load_bootstrap_updater()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            installed, candidate, state = (root / name for name in ("installed", "candidate", "state"))
            for folder in (installed, candidate, state):
                folder.mkdir()
            target = installed / "run_homelab.py"
            target.write_text("# previous working launcher\n")
            (candidate / "run_homelab.py").write_text("# failing candidate\n")
            with (patch.object(updater, "RUNTIME", state),
                  patch.object(updater, "SOURCE_ROOT", installed),
                  patch.object(updater.subprocess, "run", side_effect=subprocess.CalledProcessError(1, "probe"))):
                with self.assertRaises(subprocess.CalledProcessError):
                    updater.commit_bootstrap_handoff(candidate, {}, str(installed), str(installed))
            self.assertEqual(target.read_text(), "# previous working launcher\n")
            self.assertFalse((state / "active-bootstrap.json").exists())

    def test_bootstrap_log_rotation_names_ist_day(self):
        from datetime import datetime, timezone
        bootstrap = load_bootstrap()
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "bootstrap.log"
            path.write_text("old log\n")
            rollover = datetime(2026, 12, 4, 18, 30, tzinfo=timezone.utc).timestamp()
            handler = bootstrap.BootstrapLogHandler(path, when="midnight", utc=True, backupCount=7)
            try:
                handler.rolloverAt = rollover
                with patch.object(bootstrap.time, "time", return_value=rollover + 1):
                    handler.doRollover()
                self.assertTrue(Path(str(path) + ".2026-12-04").exists())
            finally:
                handler.close()

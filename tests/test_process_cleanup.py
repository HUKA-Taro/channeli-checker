"""An exited supervisor must not leave a worker holding the single-instance lock."""
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch, call

from tests.test_runtime import load_bootstrap
import runtime_control
import runtime_supervisor


class ProcessCleanupTests(unittest.TestCase):
    def test_supervisor_owner_check_detects_bootstrap_death(self):
        with patch.dict(os.environ, {"CHECKER_BOOTSTRAP_PID": "123"}), \
                patch.object(runtime_supervisor.os, "getppid", return_value=123):
            self.assertTrue(runtime_supervisor.bootstrap_alive())
        with patch.dict(os.environ, {"CHECKER_BOOTSTRAP_PID": "123"}), \
                patch.object(runtime_supervisor.os, "getppid", return_value=1):
            self.assertFalse(runtime_supervisor.bootstrap_alive())

    def test_supervisor_stops_worker_when_bootstrap_dies(self):
        worker = SimpleNamespace(pid=44)
        stop = SimpleNamespace(is_set=lambda: False, wait=lambda _: False)
        with tempfile.TemporaryDirectory() as directory, \
                patch.object(runtime_supervisor, "RUNTIME", Path(directory)), \
                patch.object(runtime_control, "RUNTIME", Path(directory)), \
                patch.object(runtime_supervisor, "bootstrap_alive", side_effect=[True, True, False]), \
                patch.object(runtime_supervisor, "configure_logging"), \
                patch.object(runtime_supervisor.signal, "signal"), \
                patch.object(runtime_supervisor.threading, "Event", return_value=stop), \
                patch.object(runtime_supervisor, "python_for", return_value=Path(sys.executable)), \
                patch.object(runtime_supervisor, "git", return_value="a" * 40), \
                patch.object(runtime_supervisor, "release_metadata", return_value={"version": "v1.0.0", "commit": "a" * 12}), \
                patch.object(runtime_supervisor, "bootstrap_metadata", return_value={"version": "v1.0.0", "commit": "a" * 12}), \
                patch.object(runtime_supervisor, "write_json"), \
                patch.object(runtime_supervisor, "read_json", return_value={}), \
                patch.object(runtime_supervisor.subprocess, "Popen", return_value=worker), \
                patch.object(runtime_supervisor, "stop_worker") as cleanup, \
                patch.object(sys, "argv", ["supervisor", "key.json"]):
            self.assertEqual(runtime_supervisor.main(), 1)
            cleanup.assert_called_once_with(worker)

    def test_descendants_are_cleaned_after_live_leader_exits_on_sigterm(self):
        bootstrap = load_bootstrap()
        process = SimpleNamespace(pid=123, poll=lambda: None, wait=Mock(return_value=-15))
        with patch.object(bootstrap.os, "killpg", create=True) as killpg, \
                patch.object(bootstrap.signal, "SIGKILL", 9, create=True):
            bootstrap.stop_process(process)
        self.assertEqual(killpg.call_args_list, [call(123, signal.SIGTERM), call(123, 9)])

    def test_dead_leader_still_cleans_its_owned_process_group(self):
        bootstrap = load_bootstrap()
        process = SimpleNamespace(pid=123, poll=lambda: 1)
        with patch.object(bootstrap.os, "killpg", create=True) as killpg, \
                patch.object(bootstrap.signal, "SIGKILL", 9, create=True):
            bootstrap.stop_process(process)
        killpg.assert_called_once_with(123, 9)

    @unittest.skipUnless(os.name == "posix", "Requires Linux process groups and flock")
    def test_exited_supervisor_orphan_releases_real_lock(self):
        import fcntl
        bootstrap = load_bootstrap()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            worker = (
                "import fcntl,pathlib,sys,time; "
                "lock=open(sys.argv[1],'a+b'); fcntl.flock(lock,fcntl.LOCK_EX); "
                "pathlib.Path(sys.argv[2]).write_text('ready'); time.sleep(120)"
            )
            leader_code = (
                "import subprocess,sys,pathlib,time; "
                "subprocess.Popen([sys.executable,'-c',sys.argv[1],sys.argv[2],sys.argv[3]]); "
                "exec('while not pathlib.Path(sys.argv[3]).exists(): time.sleep(.01)'); "
                "sys.exit(1)"
            )
            process = subprocess.Popen([sys.executable, "-c", leader_code, worker,
                                        str(root / "run.lock"), str(root / "ready")], start_new_session=True)
            try:
                self.assertEqual(process.wait(timeout=15), 1)
                with (root / "run.lock").open("a+b") as lock:
                    with self.assertRaises(BlockingIOError):
                        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    bootstrap.stop_process(process)
                    deadline = time.monotonic() + 10
                    while True:
                        try:
                            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                            break
                        except BlockingIOError:
                            if time.monotonic() >= deadline:
                                self.fail("Orphan worker still holds run.lock")
                            time.sleep(.05)
            finally:
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                process.wait(timeout=10)

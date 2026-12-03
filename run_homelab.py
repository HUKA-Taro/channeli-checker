"""Persistent Linux bootstrap for the managed Channel i checker."""

import argparse
import fcntl
import json
import logging
from logging.handlers import TimedRotatingFileHandler
import os
from pathlib import Path
import signal
import subprocess
import sys
import threading
import time

ROOT = Path(__file__).resolve().parent
SOURCE_ROOT = Path(os.environ.get("CHECKER_SOURCE_ROOT", str(ROOT))).resolve()
RUNTIME = Path(os.environ.get("CHECKER_RUNTIME_DIR", str(ROOT / ".local-checker"))).resolve()
RUNTIME_UPDATE_EXIT = 75
BOOTSTRAP_UPDATE_EXIT = 76
READY_STABILITY_SECONDS = 60
STARTUP_TIMEOUT_SECONDS = 900
STOP = threading.Event()


def read_json(name, default=None):
    try:
        return json.loads((RUNTIME / name).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {} if default is None else default


def write_json(name, value):
    RUNTIME.mkdir(mode=0o700, parents=True, exist_ok=True)
    target = RUNTIME / name
    temporary = target.with_name(f".{target.name}.{os.getpid()}.tmp")
    with temporary.open("w", encoding="utf-8") as stream:
        json.dump(value, stream, separators=(",", ":"))
        stream.flush()
        os.fsync(stream.fileno())
    os.chmod(temporary, 0o600)
    os.replace(temporary, target)


def allowed_release(path):
    resolved = Path(path).resolve()
    releases = (RUNTIME / "releases").resolve()
    allowed_roots = {ROOT.resolve(), SOURCE_ROOT}
    try:
        resolved.relative_to(releases)
        allowed = True
    except ValueError:
        allowed = resolved in allowed_roots
    if not allowed or not resolved.is_dir():
        raise ValueError(f"Release path is outside the managed directories: {resolved}")
    return resolved


def active_record(fallback=None):
    saved = read_json("active-release.json")
    path = saved.get("path") or str(fallback or ROOT)
    saved["path"] = str(allowed_release(path))
    return saved


def configure_bootstrap_logging():
    RUNTIME.mkdir(mode=0o700, parents=True, exist_ok=True)
    logger = logging.getLogger()
    logger.setLevel(logging.INFO)
    if not logger.handlers:
        handler = TimedRotatingFileHandler(
            RUNTIME / "bootstrap.log", when="midnight", backupCount=7,
            utc=True, encoding="utf-8",
        )
        handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
        logger.addHandler(handler)


def runtime_environment(handoff_token=None):
    env = os.environ.copy()
    env.update({
        "CHECKER_RUNTIME_DIR": str(RUNTIME),
        "CHECKER_MANAGED": "1",
        "CHECKER_SOURCE_ROOT": str(SOURCE_ROOT),
        "CHECKER_BOOTSTRAP_ROOT": str(ROOT),
    })
    if handoff_token:
        env["CHECKER_BOOTSTRAP_HANDOFF_TOKEN"] = handoff_token
    return env


def stop_process(process, timeout=120):
    if process.poll() is not None:
        return
    try:
        os.killpg(process.pid, signal.SIGTERM)
    except (ProcessLookupError, PermissionError):
        process.terminate()
    try:
        process.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            process.kill()
        process.wait()


def restore_previous(active, failed_path, reason):
    previous = active.get("previous")
    try:
        previous = allowed_release(previous) if previous else None
    except (ValueError, OSError):
        previous = None
    if previous is None:
        logging.error("No valid rollback release for %s", failed_path)
        return False
    write_json("active-release.json", {
        "path": str(previous), "failed_path": str(failed_path),
    })
    write_json("rejected-release.json", {"path": str(failed_path)})
    write_json("update-status.json", {
        "state": "rolled_back", "reason": reason, "failed_release": str(failed_path),
        "at": time.time(),
    })
    logging.error("Rolled back %s to %s: %s", failed_path, previous, reason)
    return True


def ready_for(process, status):
    if status.get("pid") != process.pid:
        return False, None
    worker_pid = status.get("worker_pid")
    health = read_json("worker-health.json")
    if (not isinstance(worker_pid, int) or health.get("pid") != worker_pid
            or not isinstance(health.get("cycles"), int) or health["cycles"] < 1):
        return False, None
    return True, (process.pid, worker_pid)


def run_supervisor(key_path, release, on_ready=None, handoff_token=None):
    release = allowed_release(release)
    supervisor = release / "runtime_supervisor.py"
    if not supervisor.is_file():
        raise FileNotFoundError(f"Managed runtime is missing {supervisor.name}")
    for marker in ("supervisor-ready.json", "worker-ready.json", "worker-health.json"):
        (RUNTIME / marker).unlink(missing_ok=True)
    process = subprocess.Popen(
        [sys.executable, str(supervisor), str(key_path)],
        cwd=release, env=runtime_environment(handoff_token), start_new_session=True,
    )
    started = time.monotonic()
    stable_since = None
    stable_key = None
    confirmed = False
    ready_callback_sent = False
    try:
        while not STOP.is_set() and process.poll() is None:
            status = read_json("supervisor-ready.json")
            is_ready, key = ready_for(process, status)
            if is_ready:
                if stable_key != key:
                    stable_key = key
                    stable_since = time.monotonic()
                if stable_since is not None and time.monotonic() - stable_since >= READY_STABILITY_SECONDS:
                    confirmed = True
                    if on_ready and not ready_callback_sent:
                        on_ready(status)
                        ready_callback_sent = True
            else:
                stable_key = None
                stable_since = None
            if not confirmed and time.monotonic() - started > STARTUP_TIMEOUT_SECONDS:
                logging.error("Runtime did not complete startup within %ss", STARTUP_TIMEOUT_SECONDS)
                stop_process(process)
                break
            STOP.wait(1)
    except Exception:
        stop_process(process)
        raise
    if STOP.is_set():
        stop_process(process)
    return process.returncode, confirmed


def candidate_ready_callback(token, release, active, previous_bootstrap=None):
    def mark_ready(status):
        previous_runtime = active.get("previous") or str(SOURCE_ROOT)
        previous_bootstrap_path = previous_bootstrap or read_json(
            "pending-bootstrap-update.json"
        ).get("previous_bootstrap", str(SOURCE_ROOT))
        write_json("active-release.json", {
            "path": str(release), "previous": str(previous_runtime),
            "commit": status.get("runtime_commit"),
        })
        write_json("active-bootstrap.json", {
            "path": str(ROOT), "previous": str(previous_bootstrap_path),
            "commit": status.get("bootstrap_commit"),
            "version": status.get("bootstrap_version"),
        })
        write_json("update-status.json", {
            "state": "bootstrap_candidate_ready", "version": status.get("runtime_version"),
            "bootstrap_version": status.get("bootstrap_version"),
            "commit": status.get("runtime_commit"), "at": time.time(),
        })
        write_json(f"bootstrap-ready-{token}.json", {
            "token": token, "pid": os.getpid(), "release": str(release),
            "supervisor_pid": status.get("pid"), "worker_pid": status.get("worker_pid"),
            "ready_at": time.time(),
        })
        logging.info("Candidate bootstrap is healthy and has taken ownership: %s", ROOT)
    return mark_ready


def run_locked(key_path, initial_release=None, handoff_token=None, previous_bootstrap=None):
    first = True
    restart_failures = 0
    token = handoff_token
    while not STOP.is_set():
        current = active_record(initial_release if first and initial_release else ROOT)
        release = allowed_release(initial_release) if first and initial_release else allowed_release(current["path"])
        if first and initial_release:
            saved_path = read_json("active-release.json").get("path", str(SOURCE_ROOT))
            current = {"path": str(release), "previous": saved_path}
        first = False
        callback = candidate_ready_callback(
            token, release, current, previous_bootstrap
        ) if token else None
        try:
            return_code, confirmed = run_supervisor(
                key_path, release, callback, handoff_token=token
            )
        except Exception:
            logging.exception("Could not start managed runtime from %s", release)
            return "failed", {"release": str(release), "reason": "Runtime could not start"}

        if token and callback and read_json(f"bootstrap-ready-{token}.json").get("token") == token:
            token = None
        if STOP.is_set():
            return "stopped", {}
        if return_code == RUNTIME_UPDATE_EXIT:
            restart_failures = 0
            continue
        if return_code == BOOTSTRAP_UPDATE_EXIT:
            return "bootstrap_update", read_json("pending-bootstrap-update.json")
        if token:
            return "candidate_failed", {
                "release": str(release), "reason": "Candidate failed before the handoff readiness check",
            }
        if not confirmed:
            restore_previous(current, release, "Runtime failed its startup readiness window")
        restart_failures += 1
        delay = min(60, 2 ** min(restart_failures, 6))
        logging.error("Runtime exited (%s); retrying in %ss", return_code, delay)
        STOP.wait(delay)
    return "stopped", {}


def rollback_bootstrap_transition(candidate, reason):
    pending = read_json("pending-bootstrap-update.json")
    previous_runtime = pending.get("previous_runtime")
    previous_bootstrap = pending.get("previous_bootstrap")
    active = read_json("active-release.json")
    if previous_runtime and active.get("path") == str(candidate):
        write_json("active-release.json", {
            "path": previous_runtime, "previous": pending.get("older_runtime"),
        })
    bootstrap = read_json("active-bootstrap.json")
    if previous_bootstrap and bootstrap.get("path") == str(candidate):
        write_json("active-bootstrap.json", {
            "path": previous_bootstrap, "previous": pending.get("older_bootstrap"),
        })
    write_json("rejected-release.json", {"path": str(candidate)})
    write_json("update-status.json", {
        "state": "rolled_back", "failed_release": str(candidate),
        "reason": reason, "at": time.time(),
    })
    (RUNTIME / "pending-bootstrap-update.json").unlink(missing_ok=True)


def handoff_to_candidate(key_path, pending):
    try:
        candidate = allowed_release(pending["candidate"])
        helper = candidate / "bootstrap_updater.py"
        if not helper.is_file():
            raise FileNotFoundError("Candidate release has no bootstrap updater")
    except (KeyError, ValueError, OSError) as error:
        logging.exception("Invalid bootstrap update request")
        return False
    env = runtime_environment()
    process = None
    try:
        process = subprocess.Popen(
            [sys.executable, str(helper), "--key", str(key_path)],
            cwd=candidate, env=env, start_new_session=True,
        )
        while not STOP.is_set():
            code = process.poll()
            if code is not None:
                if code == 0:
                    logging.info("Bootstrap handoff completed to %s", candidate)
                    return True
                logging.error("Temporary updater exited with code %s", code)
                # If the helper failed unexpectedly, stop only its candidate process group.
                try:
                    os.killpg(process.pid, signal.SIGTERM)
                except (ProcessLookupError, PermissionError):
                    pass
                rollback_bootstrap_transition(candidate, "Temporary bootstrap updater failed")
                return False
            STOP.wait(1)
    except Exception:
        logging.exception("Could not start temporary bootstrap updater")
        if process is not None:
            stop_process(process)
        rollback_bootstrap_transition(candidate, "Temporary bootstrap updater could not start")
        return False
    if process is not None:
        stop_process(process)
        rollback_bootstrap_transition(candidate, "Bootstrap handoff was stopped")
    return False


def stop(*_):
    STOP.set()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("firebase_key", type=Path)
    parser.add_argument("--initial-release", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--handoff-token", help=argparse.SUPPRESS)
    parser.add_argument("--previous-bootstrap", type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    key_path = args.firebase_key.resolve()
    if not key_path.is_file():
        parser.error("Firebase Admin key file does not exist")
    if key_path.stat().st_mode & 0o077:
        parser.error("Restrict the Firebase Admin key to the service user (chmod 600)")
    if args.initial_release:
        args.initial_release = allowed_release(args.initial_release)
    RUNTIME.mkdir(mode=0o700, parents=True, exist_ok=True)
    configure_bootstrap_logging()
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    while not STOP.is_set():
        try:
            with (RUNTIME / "updater.lock").open("a+b") as lock:
                try:
                    fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    parser.exit(1, "Another managed checker bootstrap is already running.\n")
                outcome, details = run_locked(
                    key_path, args.initial_release, args.handoff_token,
                    str(args.previous_bootstrap.resolve()) if args.previous_bootstrap else None,
                )
        except OSError:
            logging.exception("Bootstrap lock or runtime-state error")
            return 1
        if outcome == "bootstrap_update":
            if handoff_to_candidate(key_path, details):
                return 0
            if STOP.is_set():
                return 0
            # The old bootstrap remains available and reacquires the lock after rollback.
            args.initial_release = None
            args.handoff_token = None
            continue
        if outcome in {"failed", "candidate_failed"}:
            logging.error("Bootstrap stopped: %s", details)
            return 1
        return 0
    return 0


if __name__ == "__main__":
    os.umask(0o077)
    raise SystemExit(main())

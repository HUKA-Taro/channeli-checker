"""Versioned supervisor for the Channel i checker worker and managed releases."""

import ast
import hashlib
import json
import logging
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import threading
import time
from urllib.request import Request, urlopen

from runtime_control import RUNTIME, audit_event, configure_logging, scheduler_interval, read_json, write_json

ROOT = Path(__file__).resolve().parent
SOURCE = Path(os.environ.get("CHECKER_SOURCE_ROOT", str(ROOT))).resolve()
BOOTSTRAP = Path(os.environ.get("CHECKER_BOOTSTRAP_ROOT", str(ROOT))).resolve()
ORIGIN = "https://github.com/HUKA-Taro/channeli-checker.git"
LATEST = "https://api.github.com/repos/HUKA-Taro/channeli-checker/releases/latest"
RUNTIME_UPDATE_EXIT = 75
BOOTSTRAP_UPDATE_EXIT = 76
WORKER_STARTUP_TIMEOUT = 900
WORKER_STABLE_SECONDS = 30
WORKER_RECOVERY_SECONDS = 300
WORKER_HEALTH_GRACE_SECONDS = 120
MIN_WORKER_HEALTH_AGE_SECONDS = 300


def git(*args, cwd=None):
    return subprocess.check_output(
        ["git", "-c", "core.hooksPath=/dev/null", *args],
        cwd=cwd or SOURCE, text=True, timeout=60,
    ).strip()


def python_for(root):
    requirements_path = root / "requirements.txt"
    requirements = requirements_path.read_bytes()
    digest = hashlib.sha256(requirements).hexdigest()[:20]
    env = RUNTIME / "environments" / digest
    python = env / "bin" / "python"
    ready = env / ".ready"
    if not ready.is_file():
        env.parent.mkdir(parents=True, exist_ok=True)
        subprocess.run(
            [sys.executable, "-m", "venv", str(env)],
            check=True, timeout=120,
        )
        subprocess.run(
            [str(python), "-m", "pip", "install", "--disable-pip-version-check",
             "-r", str(requirements_path)],
            check=True, timeout=600,
        )
        ready.write_text(digest, encoding="ascii")
    return python


def stop_worker(worker):
    if worker is None or worker.poll() is not None:
        return
    worker.terminate()
    try:
        worker.wait(timeout=120)
    except subprocess.TimeoutExpired:
        worker.kill()
        worker.wait()


def worker_health_stale(health, now=None):
    checked = health.get("last_cycle_at") if isinstance(health, dict) else None
    if type(checked) not in (int, float):
        return True
    age = (time.time() if now is None else now) - checked
    allowed_age = max(MIN_WORKER_HEALTH_AGE_SECONDS,
                      scheduler_interval() + WORKER_HEALTH_GRACE_SECONDS)
    return age > allowed_age


def progress(state, **details):
    write_json("update-status.json", {"state": state, "at": time.time(), **details})
    logging.info("Checker update: %s %s", state, details)


def source_digest(path):
    file = path / "run_homelab.py"
    return hashlib.sha256(file.read_bytes()).hexdigest() if file.is_file() else None


def validate_python_sources(root):
    for path in root.rglob("*.py"):
        if {".git", "__pycache__"} & set(path.parts):
            continue
        ast.parse(path.read_text(encoding="utf-8"), filename=str(path))


def stage_update(current, trigger="hourly", request_id=None):
    progress("checking", trigger=trigger)
    audit_event("checker_update_check_started", trigger=trigger, request_id=request_id)
    with urlopen(
        Request(LATEST, headers={"Accept": "application/vnd.github+json",
                                 "User-Agent": "ChanneliChecker-Updater"}),
        timeout=20,
    ) as response:
        release = json.load(response)
    tag = release.get("tag_name", "")
    if release.get("draft") or release.get("prerelease") or not re.fullmatch(r"v[0-9]+\.[0-9]+\.[0-9]+", tag):
        raise ValueError("Expected a stable semantic-version GitHub release")

    git(
        "fetch", "--no-tags", ORIGIN,
        "refs/heads/main:refs/remotes/checker-updater/main",
        f"refs/tags/{tag}:refs/tags/{tag}",
    )
    target = git("rev-parse", f"refs/tags/{tag}^{{commit}}")
    if target == current:
        progress("already_current", version=tag, commit=target)
        audit_event("checker_update_check_completed", trigger=trigger,
                    request_id=request_id, result="already_current", version=tag)
        return None
    if git("merge-base", current, target) != current:
        raise ValueError("Release is not a forward update from the installed checker")
    if git("merge-base", target, "refs/remotes/checker-updater/main") != target:
        raise ValueError("Release commit is not on the official main branch")
    if re.fullmatch(r"v[0-9]+\.[0-9]+\.[0-9]+", read_json("runtime.json").get("version", "")):
        installed = read_json("runtime.json")["version"]
        if tuple(map(int, tag[1:].split("."))) <= tuple(map(int, installed[1:].split("."))):
            raise ValueError("Release version does not advance the installed version")

    candidate = (RUNTIME / "releases" / target).resolve()
    if read_json("rejected-release.json").get("path") == str(candidate):
        raise ValueError("This release previously failed startup; publish a corrected release")
    progress("preparing", version=tag, commit=target)
    candidate.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    if not candidate.exists():
        git("worktree", "add", "--detach", str(candidate), target)
    required = (
        "run_homelab.py", "runtime_supervisor.py", "runtime_control.py",
        "run_local.py", "bootstrap_updater.py", "requirements.txt",
    )
    if any(not (candidate / name).is_file() for name in required):
        raise ValueError("Release is missing files required by the managed updater")
    validate_python_sources(candidate)
    python = python_for(candidate)
    subprocess.run([str(python), "-m", "pip", "check"], check=True, timeout=120)

    bootstrap_changed = source_digest(BOOTSTRAP) != source_digest(candidate)
    previous_runtime = str(ROOT)
    if bootstrap_changed:
        old_bootstrap = bootstrap_metadata(BOOTSTRAP)
        active_bootstrap = read_json("active-bootstrap.json")
        pending = {
            "candidate": str(candidate), "previous_runtime": previous_runtime,
            "previous_bootstrap": str(BOOTSTRAP),
            "older_runtime": read_json("active-release.json").get("previous"),
            "older_bootstrap": active_bootstrap.get("previous"),
            "previous_bootstrap_version": old_bootstrap["version"],
            "previous_bootstrap_commit": old_bootstrap["commit"],
            "version": tag, "commit": target, "requested_at": time.time(),
            "request_id": request_id,
        }
        write_json("pending-bootstrap-update.json", pending)
        progress("bootstrap_handoff_pending", version=tag, commit=target,
                 bootstrap_changed=True)
        audit_event("checker_update_available", trigger=trigger,
                    request_id=request_id, version=tag, mode="bootstrap")
        return {"mode": "bootstrap", "path": str(candidate)}

    # Persist validation before selecting the candidate so a service restart
    # cannot bypass its first functional startup check.
    write_json("runtime-validation.json", {"candidate": str(candidate)})
    write_json("active-release.json", {
        "path": str(candidate), "previous": previous_runtime,
        "version": tag, "commit": target,
    })
    progress("starting", version=tag, commit=target, bootstrap_changed=False)
    audit_event("checker_update_available", trigger=trigger,
                request_id=request_id, version=tag, mode="runtime")
    return {"mode": "runtime", "path": str(candidate)}


def release_metadata(root):
    def git_value(*args):
        try:
            return git(*args, cwd=root)
        except (OSError, subprocess.SubprocessError):
            return ""
    return {
        "version": git_value("describe", "--tags", "--exact-match") or "untagged",
        "commit": git_value("rev-parse", "--short=12", "HEAD") or "unknown",
    }


def bootstrap_metadata(root):
    """Use the recorded release for an installed launcher outside the Git worktree."""
    saved = read_json("active-bootstrap.json")
    version, commit = saved.get("version"), saved.get("commit")
    if (saved.get("path") == str(Path(root).resolve())
            and isinstance(version, str) and isinstance(commit, str)):
        return {"version": version, "commit": commit}
    return release_metadata(root)


def bootstrap_alive():
    """A supervised process must not outlive its bootstrap and retain run.lock."""
    owner = os.environ.get("CHECKER_BOOTSTRAP_PID")
    return owner is None or owner == str(os.getppid())


def main():
    configure_logging("supervisor")
    stop = threading.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())
    if not bootstrap_alive():
        return 1
    python = python_for(ROOT)
    current = git("rev-parse", "HEAD", cwd=ROOT)
    runtime_meta = release_metadata(ROOT)
    bootstrap_meta = bootstrap_metadata(BOOTSTRAP)
    write_json("runtime.json", {
        "version": runtime_meta["version"], "commit": current[:12],
        "runtime_version": runtime_meta["version"], "runtime_commit": current[:12],
        "bootstrap_version": bootstrap_meta["version"],
        "bootstrap_commit": bootstrap_meta["commit"],
        "bootstrap_root": str(BOOTSTRAP), "started_at": time.time(), "managed": True,
    })

    worker = None
    next_update = 0
    failures = 0
    startup = time.monotonic()
    stable_since = None
    ready_worker_pid = None
    observed_worker_cycle = None
    try:
        while not stop.is_set():
            if not bootstrap_alive():
                logging.error("Bootstrap exited; stopping its supervised polling worker")
                return 1
            if worker is None or worker.poll() is not None:
                if worker is not None:
                    stop_worker(worker)
                    worker = None
                    stable_since = None
                    ready_worker_pid = None
                    failures += 1
                    logging.error("Worker exited; consecutive startup failures: %s", failures)
                    if failures >= 5:
                        return 1
                    if stop.wait(min(60, 2 ** min(failures, 6))):
                        break
                for marker in ("worker-ready.json", "worker-health.json"):
                    (RUNTIME / marker).unlink(missing_ok=True)
                worker = subprocess.Popen(
                    [str(python), str(ROOT / "run_local.py"),
                     "--firebase-key", sys.argv[1]],
                    cwd=ROOT,
                )
                startup = time.monotonic()

            restart = RUNTIME / "restart-worker"
            if restart.exists():
                restart.unlink(missing_ok=True)
                stop_worker(worker)
                worker = None
                stable_since = None
                ready_worker_pid = None
                startup = time.monotonic()
                continue

            health = read_json("worker-health.json")
            worker_ready = (
                health.get("pid") == worker.pid
                and isinstance(health.get("cycles"), int)
                and health["cycles"] >= 1
            )
            if worker_ready and worker_health_stale(health):
                logging.error("Worker health is stale; restarting the polling worker")
                stop_worker(worker)
                worker = None
                failures += 1
                if failures >= 5:
                    logging.error("Worker stalled repeatedly; allowing bootstrap recovery")
                    return 1
                stable_since = None
                ready_worker_pid = None
                startup = time.monotonic()
                continue
            if worker_ready:
                cycle_advanced = (
                    ready_worker_pid == worker.pid and observed_worker_cycle is not None
                    and health["cycles"] > observed_worker_cycle
                )
                observed_worker_cycle = health["cycles"]
                if stable_since is None or ready_worker_pid != worker.pid:
                    stable_since = time.monotonic()
                    ready_worker_pid = worker.pid
                if time.monotonic() - stable_since >= WORKER_STABLE_SECONDS:
                    if (cycle_advanced
                            and time.monotonic() - stable_since >= WORKER_RECOVERY_SECONDS):
                        failures = 0
                    ready = read_json("supervisor-ready.json")
                    if ready.get("pid") != os.getpid() or ready.get("worker_pid") != worker.pid:
                        write_json("supervisor-ready.json", {
                            "pid": os.getpid(), "worker_pid": worker.pid,
                            "worker_cycle": health.get("cycles"),
                            "worker_cycle_at": health.get("last_cycle_at"),
                            "ready_at": time.time(),
                            "runtime_version": runtime_meta["version"],
                            "runtime_commit": current[:12],
                            "bootstrap_version": bootstrap_meta["version"],
                            "bootstrap_commit": bootstrap_meta["commit"],
                        })
                    if read_json("update-status.json").get("state") in {
                        "starting", "bootstrap_candidate_ready",
                    }:
                        progress("updated", version=runtime_meta["version"],
                                 commit=current[:12], bootstrap_version=bootstrap_meta["version"])
            else:
                stable_since = None
                ready_worker_pid = None
                if time.monotonic() - startup > WORKER_STARTUP_TIMEOUT:
                    logging.error("Worker did not finish its first polling cycle")
                    return 1

            marker = RUNTIME / "update-request"
            requested = marker.exists()
            request_info = read_json("update-request") if requested else {}
            handoff_token = os.environ.get("CHECKER_BOOTSTRAP_HANDOFF_TOKEN")
            handoff_pending = bool(
                handoff_token and (RUNTIME / "bootstrap-transition.json").is_file()
            )
            restart_pending = read_json("restart-confirmation.json")
            handoff_pending = handoff_pending or restart_pending.get("candidate") == str(ROOT)
            if handoff_pending:
                next_update = time.monotonic() + 3600
            if (requested and not handoff_pending and stable_since is not None
                    and time.monotonic() - stable_since >= WORKER_STABLE_SECONDS):
                marker.unlink(missing_ok=True)
            if (stable_since is not None
                    and time.monotonic() - stable_since >= WORKER_STABLE_SECONDS
                    and not handoff_pending
                    and (requested or time.monotonic() >= next_update)):
                next_update = time.monotonic() + 3600
                try:
                    trigger = "remote_request" if requested else "hourly"
                    request_id = request_info.get("request_id") if requested else None
                    result = stage_update(current, trigger=trigger, request_id=request_id)
                    if result:
                        return BOOTSTRAP_UPDATE_EXIT if result["mode"] == "bootstrap" else RUNTIME_UPDATE_EXIT
                except Exception as error:
                    progress(
                        "failed",
                        reason=str(error) if isinstance(error, ValueError) else type(error).__name__,
                    )
                    audit_event("checker_update_check_failed", trigger=trigger,
                                request_id=request_id,
                                error_type=type(error).__name__)
                    logging.exception("Update preparation failed; keeping the active checker")
            stop.wait(2)
    finally:
        stop_worker(worker)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

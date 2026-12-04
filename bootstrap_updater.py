"""Temporary, transactional helper used only when replacing the bootstrap."""

import argparse
import fcntl
import json
import logging
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
from uuid import uuid4

RUNTIME = Path(os.environ.get("CHECKER_RUNTIME_DIR", "")).resolve()
SOURCE_ROOT = Path(os.environ.get("CHECKER_SOURCE_ROOT", "")).resolve()
STOP = False
STARTUP_TIMEOUT_SECONDS = 900
POST_READY_STABILITY_SECONDS = 30


def read_json(name):
    try:
        data = json.loads((RUNTIME / name).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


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


def release_path(value):
    candidate = Path(value).resolve()
    releases = (RUNTIME / "releases").resolve()
    if candidate != SOURCE_ROOT:
        try:
            candidate.relative_to(releases)
        except ValueError as error:
            raise ValueError("Release is outside the managed directories") from error
    if not candidate.is_dir():
        raise ValueError("Candidate release directory does not exist")
    return candidate


def candidate_is_healthy(process, token, candidate):
    if process.poll() is not None:
        return False
    ready = read_json(f"bootstrap-ready-{token}.json")
    active_runtime = read_json("active-release.json")
    active_bootstrap = read_json("active-bootstrap.json")
    supervisor = read_json("supervisor-ready.json")
    worker = read_json("worker-health.json")
    return bool(
        ready.get("token") == token
        and ready.get("pid") == process.pid
        and Path(ready.get("release", "")).resolve() == candidate
        and active_runtime.get("path") == str(candidate)
        and active_bootstrap.get("path") == str(candidate)
        and supervisor.get("pid") == ready.get("supervisor_pid")
        and supervisor.get("worker_pid") == ready.get("worker_pid")
        and worker.get("pid") == ready.get("worker_pid")
        and isinstance(worker.get("cycles"), int)
        and worker["cycles"] >= 1
    )


def stop_candidate(process):
    if process is None or process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(timeout=120)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()


def rollback(candidate, previous_runtime, previous_bootstrap, reason):
    active_runtime = read_json("active-release.json")
    if active_runtime.get("path") == str(candidate):
        write_json("active-release.json", {
            "path": previous_runtime, "previous": None,
        })
    active_bootstrap = read_json("active-bootstrap.json")
    if active_bootstrap.get("path") == str(candidate):
        write_json("active-bootstrap.json", {
            "path": previous_bootstrap, "previous": None,
        })
    write_json("rejected-release.json", {"path": str(candidate)})
    write_json("update-status.json", {
        "state": "rolled_back", "failed_release": str(candidate),
        "reason": reason, "at": time.time(),
    })
    for name in ("pending-bootstrap-update.json", "bootstrap-transition.json"):
        (RUNTIME / name).unlink(missing_ok=True)
    logging.error("Bootstrap handoff rolled back: %s", reason)


def stop(*_):
    global STOP
    STOP = True


def main():
    global RUNTIME, SOURCE_ROOT
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--key", required=True, type=Path)
    args = parser.parse_args()
    if not RUNTIME.is_absolute() or not RUNTIME.exists():
        parser.error("The persistent checker runtime directory is unavailable")
    key_path = args.key.resolve()
    if not key_path.is_file() or key_path.stat().st_mode & 0o077:
        parser.error("Firebase Admin key is missing or is not restricted to the service user")
    logging.basicConfig(
        filename=RUNTIME / "bootstrap.log", level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    pending = read_json("pending-bootstrap-update.json")
    try:
        candidate = release_path(pending["candidate"])
        previous_runtime = str(release_path(pending["previous_runtime"]))
        previous_bootstrap = str(Path(pending["previous_bootstrap"]).resolve())
        if not (candidate / "run_homelab.py").is_file():
            raise FileNotFoundError("Candidate bootstrap is missing")
        if not (candidate / "bootstrap_updater.py").is_file():
            raise FileNotFoundError("Candidate temporary updater is missing")
    except (KeyError, ValueError, OSError) as error:
        logging.exception("Invalid pending bootstrap update")
        return 1

    token = uuid4().hex
    ready_file = RUNTIME / f"bootstrap-ready-{token}.json"
    ready_file.unlink(missing_ok=True)
    write_json("bootstrap-transition.json", {
        "token": token, "candidate": str(candidate), "started_at": time.time(),
        "updater_pid": os.getpid(),
    })
    write_json("update-status.json", {
        "state": "bootstrap_handoff_starting", "version": pending.get("version"),
        "commit": pending.get("commit"), "at": time.time(),
    })

    env = os.environ.copy()
    env.update({
        "CHECKER_RUNTIME_DIR": str(RUNTIME),
        "CHECKER_SOURCE_ROOT": str(SOURCE_ROOT),
        "CHECKER_BOOTSTRAP_ROOT": str(candidate),
    })
    command = [
        sys.executable, str(candidate / "run_homelab.py"), str(key_path),
        "--initial-release", str(candidate),
        "--previous-bootstrap", previous_bootstrap,
        "--handoff-token", token,
    ]
    candidate_process = None
    failure_reason = "Candidate bootstrap did not become healthy"
    try:
        candidate_process = subprocess.Popen(
            command, cwd=candidate, env=env,
            # Keep the candidate in this helper's process group so the old
            # bootstrap can clean up both if the helper is interrupted.
        )
        write_json("bootstrap-transition.json", {
            "token": token, "candidate": str(candidate),
            "candidate_pid": candidate_process.pid, "started_at": time.time(),
            "updater_pid": os.getpid(),
        })
        deadline = time.monotonic() + STARTUP_TIMEOUT_SECONDS
        stable_since = None
        while not STOP and time.monotonic() < deadline:
            if candidate_process.poll() is not None:
                failure_reason = f"Candidate bootstrap exited with code {candidate_process.returncode}"
                break
            if candidate_is_healthy(candidate_process, token, candidate):
                if stable_since is None:
                    stable_since = time.monotonic()
                elif time.monotonic() - stable_since >= POST_READY_STABILITY_SECONDS:
                    write_json("active-release.json", {
                        "path": str(candidate), "previous": previous_runtime,
                        "commit": pending.get("commit"),
                        "version": pending.get("version"),
                    })
                    write_json("active-bootstrap.json", {
                        "path": str(candidate), "previous": previous_bootstrap,
                        "commit": pending.get("commit"),
                        "version": pending.get("version"),
                    })
                    write_json("update-status.json", {
                        "state": "updated", "version": pending.get("version"),
                        "commit": pending.get("commit"), "bootstrap_updated": True,
                        "at": time.time(),
                    })
                    for name in ("pending-bootstrap-update.json", "bootstrap-transition.json"):
                        (RUNTIME / name).unlink(missing_ok=True)
                    logging.info("Bootstrap handoff committed to %s", candidate)
                    return 0
            else:
                stable_since = None
            time.sleep(1)
        if STOP:
            failure_reason = "Bootstrap handoff was interrupted"
        elif time.monotonic() >= deadline:
            failure_reason = f"Candidate did not become healthy within {STARTUP_TIMEOUT_SECONDS}s"
    except Exception as error:
        failure_reason = f"Temporary updater error: {type(error).__name__}"
        logging.exception("Temporary bootstrap handoff failed")
    finally:
        if candidate_process is not None and candidate_process.poll() is None:
            stop_candidate(candidate_process)
    rollback(candidate, previous_runtime, previous_bootstrap, failure_reason)
    return 1


if __name__ == "__main__":
    os.umask(0o077)
    raise SystemExit(main())

"""Temporary, transactional helper used only when replacing the bootstrap."""

import argparse
import json
import logging
import os
from pathlib import Path
import signal
import stat
import subprocess
import sys
import time
from uuid import uuid4
from run_homelab import (
    enabled_feeds_healthy, heartbeat_freshness_seconds, max_enabled_feed_interval,
)
from runtime_control import service_module_enabled

RUNTIME = Path(os.environ.get("CHECKER_RUNTIME_DIR", "")).resolve()
SOURCE_ROOT = Path(os.environ.get("CHECKER_SOURCE_ROOT", "")).resolve()
STOP = False
STARTUP_TIMEOUT_SECONDS = 900
POST_READY_STABILITY_SECONDS = 30


class ActiveDeadline:
    """Count candidate startup time only while its supervisor is not paused."""

    def __init__(self, timeout, started):
        self.timeout = timeout
        self.started = started
        self.paused_at = None
        self.paused_total = 0

    def expired(self, now, paused):
        if paused:
            if self.paused_at is None:
                self.paused_at = now
        elif self.paused_at is not None:
            self.paused_total += now - self.paused_at
            self.paused_at = None
        elapsed = now - self.started - self.paused_total
        if self.paused_at is not None:
            elapsed -= now - self.paused_at
        return elapsed >= self.timeout


def polling_interval():
    return max_enabled_feed_interval(read_settings_config())


class CandidateObservation:
    """Require continuous health and actual cycle progress for one worker."""

    def __init__(self):
        self.reset()

    def reset(self):
        self.started = None
        self.worker_pid = None
        self.last_cycle = None

    def observe(self, healthy, worker, now):
        if not healthy:
            self.reset()
            return False
        pid, cycles = worker.get("pid"), worker.get("cycles")
        if type(pid) is not int or type(cycles) is not int or cycles < 1:
            self.reset()
            return False
        if pid != self.worker_pid or self.started is None or cycles < self.last_cycle:
            self.started, self.worker_pid = now, pid
            self.last_cycle = cycles
            return False
        advanced = cycles > self.last_cycle
        self.last_cycle = cycles
        return now - self.started >= POST_READY_STABILITY_SECONDS and advanced


def read_json(name):
    try:
        data = json.loads((RUNTIME / name).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


def read_settings_config():
    config = read_json("settings.json")
    sidecar = read_json("feed-intervals.json")
    if (sidecar.get("schema_version") == 1
            and isinstance(sidecar.get("feed_intervals"), dict)):
        if config.get("feed_intervals_sidecar") is True:
            config["interval"] = sidecar.get("default_interval", config.get("interval", 5))
        config["feed_intervals"] = sidecar["feed_intervals"]
    return config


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


def atomic_replace_file(target, contents, mode):
    temporary = target.with_name(f".{target.name}.{uuid4().hex}.tmp")
    try:
        with temporary.open("xb") as stream:
            stream.write(contents)
            stream.flush()
            os.fsync(stream.fileno())
        os.chmod(temporary, mode)
        os.replace(temporary, target)
    finally:
        temporary.unlink(missing_ok=True)


def promote_bootstrap(candidate, bootstrap_root):
    """Atomically install a healthy candidate launcher and retain the old file."""
    root = Path(bootstrap_root).resolve()
    if root != SOURCE_ROOT:
        raise ValueError("Installed bootstrap must be inside the configured source checkout")
    source = candidate / "run_homelab.py"
    target = root / "run_homelab.py"
    if (not source.is_file() or source.is_symlink() or not target.is_file()
            or target.is_symlink()):
        raise FileNotFoundError("Candidate or installed bootstrap launcher is missing")

    contents = source.read_bytes()
    compile(contents, str(source), "exec")
    old_contents = target.read_bytes()
    mode = stat.S_IMODE(target.stat().st_mode)
    backup = RUNTIME / "bootstrap-backup.py"
    RUNTIME.mkdir(mode=0o700, parents=True, exist_ok=True)
    atomic_replace_file(backup, old_contents, mode)

    promotion = {"target": str(target), "backup": str(backup)}
    try:
        atomic_replace_file(target, contents, mode)
    except Exception:
        try:
            atomic_replace_file(target, old_contents, mode)
        except OSError:
            logging.exception("Could not restore bootstrap after a failed file replacement")
        raise
    return promotion


def restore_bootstrap(promotion):
    target = Path(promotion["target"])
    backup = Path(promotion["backup"])
    contents = backup.read_bytes()
    atomic_replace_file(target, contents, stat.S_IMODE(backup.stat().st_mode))
    logging.warning("Restored previous bootstrap from %s", backup)


def commit_bootstrap_handoff(candidate, pending, previous_runtime, previous_bootstrap):
    promotion = promote_bootstrap(candidate, previous_bootstrap)
    try:
        # Test the installed launcher with the same interpreter and adjacent files
        # Docker will use, before committing metadata or stopping the candidate.
        subprocess.run(
            [sys.executable, "-c",
             "import runpy,sys; m=runpy.run_path(sys.argv[1]); m['configure_bootstrap_logging']()",
             promotion["target"]],
            cwd=previous_bootstrap, check=True, timeout=30,
        )
        write_json("active-release.json", {
            "path": str(candidate), "previous": previous_runtime,
            "commit": pending.get("commit"), "version": pending.get("version"),
        })
        write_json("active-bootstrap.json", {
            "path": str(Path(promotion["target"]).parent),
            "previous": previous_bootstrap,
            "backup": promotion["backup"],
            "commit": (pending.get("commit") or "")[:12],
            "version": pending.get("version"),
        })
        requested_at = time.time()
        confirmation = {
            "state": "awaiting_restart_confirmation", "stage": "installed_restart",
            "candidate": str(candidate), "previous_runtime": previous_runtime,
            "previous_bootstrap": previous_bootstrap,
            "previous_bootstrap_version": pending.get("previous_bootstrap_version"),
            "previous_bootstrap_commit": pending.get("previous_bootstrap_commit"),
            "older_runtime": pending.get("older_runtime"),
            "older_bootstrap": pending.get("older_bootstrap"),
            "request_id": pending.get("request_id"),
            "version": pending.get("version"), "commit": pending.get("commit"),
            "backup": promotion["backup"], "target": promotion["target"],
            "requested_at": requested_at, "deadline": requested_at + STARTUP_TIMEOUT_SECONDS,
        }
        write_json("restart-confirmation.json", confirmation)
        write_json("update-status.json", {
            "state": "awaiting_restart_confirmation", "stage": "installed_restart",
            "version": pending.get("version"),
            "commit": pending.get("commit"), "bootstrap_updated": True,
            "bootstrap_backup": promotion["backup"], "at": time.time(),
        })
        for name in ("pending-bootstrap-update.json", "bootstrap-transition.json"):
            (RUNTIME / name).unlink(missing_ok=True)
    except Exception:
        (RUNTIME / "restart-confirmation.json").unlink(missing_ok=True)
        try:
            restore_bootstrap(promotion)
        except Exception:
            logging.exception("Bootstrap metadata update failed and file rollback also failed")
        raise
    logging.info(
        "Installed bootstrap %s at %s; previous launcher backed up at %s",
        pending.get("version"), promotion["target"], promotion["backup"],
    )
    return promotion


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
    heartbeat = read_json("firestore-heartbeat.json")
    now = time.time()
    checked, heartbeat_at = worker.get("last_cycle_at"), heartbeat.get("at")
    fresh_worker = type(checked) in (int, float) and 0 <= now - checked <= max(300, polling_interval() + 120)
    heartbeat_required = service_module_enabled("heartbeat")
    fresh_heartbeat = (not heartbeat_required or (type(heartbeat_at) in (int, float)
                       and 0 <= now - heartbeat_at <= heartbeat_freshness_seconds())
                       )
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
        and fresh_worker and fresh_heartbeat
        and (not heartbeat_required or heartbeat.get("pid") == worker.get("pid"))
        and enabled_feeds_healthy(worker, read_settings_config(), now)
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


def rollback(candidate, previous_runtime, previous_bootstrap, reason, pending=None,
             error_code="CANDIDATE_HEALTH_TIMEOUT"):
    pending = pending or {}
    active_runtime = read_json("active-release.json")
    if active_runtime.get("path") == str(candidate):
        write_json("active-release.json", {
            "path": previous_runtime, "previous": None,
        })
    active_bootstrap = read_json("active-bootstrap.json")
    if active_bootstrap.get("path") in {str(candidate), previous_bootstrap}:
        write_json("active-bootstrap.json", {
            "path": previous_bootstrap,
            "previous": pending.get("older_bootstrap"),
            "version": pending.get("previous_bootstrap_version"),
            "commit": pending.get("previous_bootstrap_commit"),
        })
    write_json("rejected-release.json", {"path": str(candidate)})
    write_json("update-status.json", {
        "state": "rolled_back", "failed_release": str(candidate),
        "reason": reason, "error_code": error_code,
        "stage": "installed_startup" if error_code == "INSTALLED_STARTUP_FAILED" else "candidate_validation",
        "request_id": pending.get("request_id"),
        "version": pending.get("version"), "commit": pending.get("commit"), "at": time.time(),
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
    existing_handlers = set(logging.getLogger().handlers)
    logging.basicConfig(
        filename=RUNTIME / "bootstrap.log", level=logging.INFO,
        format="%(asctime)s IST %(levelname)s %(message)s",
    )
    for handler in set(logging.getLogger().handlers) - existing_handlers:
        handler.formatter.converter = lambda timestamp: time.gmtime(timestamp + 19800)
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    pending = read_json("pending-bootstrap-update.json")
    try:
        candidate = release_path(pending["candidate"])
        previous_runtime = str(release_path(pending["previous_runtime"]))
        previous_bootstrap = str(Path(pending["previous_bootstrap"]).resolve())
        if Path(previous_bootstrap) != SOURCE_ROOT:
            raise ValueError("Installed bootstrap is outside the configured source checkout")
        if not (candidate / "run_homelab.py").is_file():
            raise FileNotFoundError("Candidate bootstrap is missing")
        if not (Path(previous_bootstrap) / "run_homelab.py").is_file():
            raise FileNotFoundError("Installed bootstrap launcher is missing")
        if not (candidate / "bootstrap_updater.py").is_file():
            raise FileNotFoundError("Candidate temporary updater is missing")
    except (KeyError, ValueError, OSError) as error:
        logging.exception("Invalid pending bootstrap update")
        write_json("update-status.json", {
            "state": "failed", "error_code": "INVALID_UPDATE_REQUEST",
            "stage": "candidate_validation", "reason": str(error),
            "version": pending.get("version"), "request_id": pending.get("request_id"),
            "at": time.time(),
        })
        return 1

    token = uuid4().hex
    ready_file = RUNTIME / f"bootstrap-ready-{token}.json"
    ready_file.unlink(missing_ok=True)
    write_json("bootstrap-transition.json", {
        "token": token, "candidate": str(candidate), "started_at": time.time(),
        "updater_pid": os.getpid(),
    })
    write_json("update-status.json", {
        "state": "validating_candidate", "stage": "candidate_validation",
        "version": pending.get("version"),
        "commit": pending.get("commit"), "request_id": pending.get("request_id"),
        "at": time.time(),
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
    error_code = "CANDIDATE_HEALTH_TIMEOUT"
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
        # One interval may recover a failed first poll; another proves ongoing
        # progress after the first successful cycle.
        startup_timeout = max(STARTUP_TIMEOUT_SECONDS, 2 * polling_interval() + 600)
        startup_deadline = ActiveDeadline(startup_timeout, time.monotonic())
        observation = CandidateObservation()
        deadline_reached = False
        while not STOP:
            paused = read_json("supervisor-ready.json").get("state") == "paused"
            if startup_deadline.expired(time.monotonic(), paused):
                deadline_reached = True
                break
            if candidate_process.poll() is not None:
                failure_reason = f"Candidate bootstrap exited with code {candidate_process.returncode}"
                error_code = "CANDIDATE_EXITED"
                break
            previous_worker, previous_started = observation.worker_pid, observation.started
            ready = observation.observe(candidate_is_healthy(candidate_process, token, candidate),
                                        read_json("worker-health.json"), time.monotonic())
            if previous_started is not None and observation.started != previous_started:
                logging.warning("Candidate observation reset: health lost or worker changed (previous worker %s)",
                                previous_worker)
            if observation.started is not None and previous_started != observation.started:
                logging.info("Observing candidate worker %s for at least %ss with advancing cycles and Firestore heartbeats",
                             observation.worker_pid, POST_READY_STABILITY_SECONDS)
            if ready:
                error_code = "INSTALLED_STARTUP_FAILED"
                commit_bootstrap_handoff(candidate, pending, previous_runtime, previous_bootstrap)
                logging.info("Bootstrap handoff committed to %s; awaiting Docker restart", candidate)
                return 0
            time.sleep(2 if paused else 1)
        if STOP:
            failure_reason = "Bootstrap handoff was interrupted"
            error_code = "UPDATE_INTERRUPTED"
        elif deadline_reached:
            failure_reason = "Candidate did not complete its healthy observation window before the startup deadline"
    except Exception as error:
        if error_code != "INSTALLED_STARTUP_FAILED":
            error_code = "UPDATE_HELPER_ERROR"
        failure_reason = f"Temporary updater error: {type(error).__name__}"
        logging.exception("Temporary bootstrap handoff failed")
    finally:
        if candidate_process is not None and candidate_process.poll() is None:
            stop_candidate(candidate_process)
    rollback(candidate, previous_runtime, previous_bootstrap, failure_reason, pending, error_code)
    return 1


if __name__ == "__main__":
    os.umask(0o077)
    raise SystemExit(main())

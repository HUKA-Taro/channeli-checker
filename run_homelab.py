"""Persistent Linux bootstrap for the managed Channel i checker."""

import argparse
import fcntl
import json
import logging
from logging.handlers import TimedRotatingFileHandler
from datetime import datetime, timedelta, timezone, time as datetime_time
import os
from pathlib import Path
import signal
import subprocess
import sys
import threading
import time
import math

# Test comment to force bootstap update to check current logic


ROOT = Path(__file__).resolve().parent
SOURCE_ROOT = Path(os.environ.get("CHECKER_SOURCE_ROOT", str(ROOT))).resolve()
RUNTIME = Path(os.environ.get("CHECKER_RUNTIME_DIR", str(ROOT / ".local-checker"))).resolve()
RUNTIME_UPDATE_EXIT = 75
BOOTSTRAP_UPDATE_EXIT = 76
READY_STABILITY_SECONDS = 60
STARTUP_TIMEOUT_SECONDS = 900
SUPERVISOR_FAILURE_LIMIT = 5
MAX_RETRY_SECONDS = 60
INSTALLED_OBSERVATION_SECONDS = 300
STOP = threading.Event()
IST = timezone(timedelta(hours=5, minutes=30))

class BootstrapFormatter(logging.Formatter):
    def formatTime(self, record, datefmt=None):
        stamp = datetime.fromtimestamp(record.created, IST)
        return stamp.strftime("%Y-%m-%d %H:%M:%S,%f")[:-3] + " IST"

class BootstrapLogHandler(TimedRotatingFileHandler):
    def computeRollover(self, currentTime):
        current = datetime.fromtimestamp(currentTime, IST)
        midnight = datetime.combine(current.date() + timedelta(days=1), datetime_time.min, tzinfo=IST)
        return int(midnight.timestamp())

    def doRollover(self):
        # The parent uses UTC to name archives; shift only the archive date to IST.
        self.rolloverAt += 19800
        try:
            super().doRollover()
        finally:
            self.rolloverAt = self.computeRollover(time.time())

def read_json(name, default=None):
    try:
        data = json.loads((RUNTIME / name).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {} if default is None else default
    if not isinstance(data, dict):
        return {} if default is None else default
    return data


def read_settings_config():
    """Read shared settings and optional per-feed sidecar without new imports."""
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
    try:
        saved["path"] = str(allowed_release(path))
        return saved
    except (TypeError, ValueError, OSError):
        logging.exception("Active runtime path is invalid; trying a safe fallback")

    for candidate in (saved.get("previous"), fallback, ROOT, SOURCE_ROOT):
        if not candidate:
            continue
        try:
            recovered = allowed_release(candidate)
        except (TypeError, ValueError, OSError):
            continue
        record = {"path": str(recovered), "failed_path": str(path)}
        write_json("active-release.json", record)
        write_json("rejected-release.json", {"path": str(path)})
        logging.error("Recovered active runtime to %s", recovered)
        return record
    raise ValueError("No safe runtime release is available")

def configure_bootstrap_logging():
    # Docker restarts this file beside an older checkout after promotion.
    # Bootstrap startup must depend only on Python's standard library.
    RUNTIME.mkdir(mode=0o700, parents=True, exist_ok=True)
    logger = logging.getLogger()
    logger.setLevel(logging.INFO)
    if not logger.handlers:
        handler = BootstrapLogHandler(
            RUNTIME / "bootstrap.log", when="midnight", backupCount=7,
            utc=True, encoding="utf-8",
        )
        handler.setFormatter(BootstrapFormatter("%(asctime)s %(levelname)s %(message)s"))
        logger.addHandler(handler)

def runtime_environment(handoff_token=None):
    env = os.environ.copy()
    env.update({
        "CHECKER_RUNTIME_DIR": str(RUNTIME),
        "CHECKER_MANAGED": "1",
        "CHECKER_SOURCE_ROOT": str(SOURCE_ROOT),
        "CHECKER_BOOTSTRAP_ROOT": str(ROOT),
        "CHECKER_BOOTSTRAP_PID": str(os.getpid()),
    })
    if handoff_token:
        env["CHECKER_BOOTSTRAP_HANDOFF_TOKEN"] = handoff_token
    return env

def stop_process(process, timeout=120):
    if process.poll() is not None:
        # A dead session leader can leave its worker alive holding run.lock.
        # This group belongs to a child launched with start_new_session=True.
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass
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
    else:
        # Waiting for the leader alone does not prove its descendants exited.
        # A worker ignoring SIGTERM must not survive holding the polling lock.
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError):
            pass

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

def enabled_feeds_healthy(health, config, now=None):
    """Readiness requires working enabled feeds, not just a progressing loop.

    Keep this helper standard-library-only: Docker restarts this launcher beside
    an older checkout, which may not have new runtime modules installed.
    """
    interval = config.get("interval", 5)
    interval = min(interval, 1800) if type(interval) is int and interval >= 1 else 5
    switches = config.get("feeds", {})
    switches = switches if isinstance(switches, dict) else {}
    overrides = config.get("feed_intervals", {})
    overrides = overrides if isinstance(overrides, dict) else {}
    feeds = health.get("feeds", {})
    feeds = feeds if isinstance(feeds, dict) else {}
    current = time.time() if now is None else now
    started = health.get("started_at")
    for name in ("notices", "placement_company", "internship_company"):
        if switches.get(name) is False:
            continue
        feed_seconds = overrides.get(name, interval)
        feed_seconds = min(feed_seconds, 1800) if type(feed_seconds) is int and feed_seconds >= 1 else interval
        if type(started) not in (int, float) or not math.isfinite(started) or not 0 <= current - started:
            return False
        info = feeds.get(name, {})
        if not isinstance(info, dict) or info.get("consecutive_failures"):
            return False
        try:
            checked = datetime.fromisoformat(info["checked_at"])
            if checked.tzinfo is None:
                checked = checked.replace(tzinfo=timezone.utc)
            if (checked.timestamp() < started
                    or not 0 <= current - checked.timestamp() <= max(300, feed_seconds + 120)):
                return False
        except (KeyError, TypeError, ValueError, OverflowError):
            return False
    return True


def max_enabled_feed_interval(config):
    interval = config.get("interval", 5)
    interval = min(interval, 1800) if type(interval) is int and interval >= 1 else 5
    switches = config.get("feeds", {})
    switches = switches if isinstance(switches, dict) else {}
    overrides = config.get("feed_intervals", {})
    overrides = overrides if isinstance(overrides, dict) else {}
    values = []
    for name in ("notices", "placement_company", "internship_company"):
        if switches.get(name) is False:
            continue
        value = overrides.get(name, interval)
        values.append(min(value, 1800) if type(value) is int and value >= 1 else interval)
    return max(values, default=interval)


def worker_scheduler_interval(config):
    interval = config.get("interval", 5)
    interval = min(interval, 1800) if type(interval) is int and interval >= 1 else 5
    switches = config.get("feeds", {})
    switches = switches if isinstance(switches, dict) else {}
    overrides = config.get("feed_intervals", {})
    overrides = overrides if isinstance(overrides, dict) else {}
    values = []
    for name in ("notices", "placement_company", "internship_company"):
        if switches.get(name) is False:
            continue
        value = overrides.get(name, interval)
        values.append(min(value, 1800) if type(value) is int and value >= 1 else interval)
    return min(values, default=interval)


def heartbeat_freshness_seconds(config=None):
    config = config if isinstance(config, dict) else read_json("service-config.json")
    cadences = config.get("cadences", {}) if isinstance(config, dict) else {}
    seconds = cadences.get("heartbeat", 30) if isinstance(cadences, dict) else 30
    seconds = seconds if type(seconds) is int and 15 <= seconds <= 3600 else 30
    return max(90, seconds * 3)


def ready_for(process, status, require_feeds=False):
    if status.get("pid") != process.pid:
        return False, None
    if status.get("state") == "paused":
        if require_feeds:
            return False, None
        return True, (process.pid, None)
    worker_pid = status.get("worker_pid")
    health = read_json("worker-health.json")
    if (not isinstance(worker_pid, int) or health.get("pid") != worker_pid
            or not isinstance(health.get("cycles"), int) or health["cycles"] < 1
            or (require_feeds and not enabled_feeds_healthy(health, read_settings_config()))):
        return False, None
    return True, (process.pid, worker_pid)

def confirm_installed_restart(release, status):
    pending = read_json("restart-confirmation.json")
    if (not pending or ROOT != SOURCE_ROOT
            or pending.get("candidate") != str(release)):
        return
    if status.get("state") == "paused":
        return
    heartbeat = read_json("firestore-heartbeat.json")
    worker = read_json("worker-health.json")
    cycles = worker.get("cycles")
    at = heartbeat.get("at")
    checked = worker.get("last_cycle_at")
    settings_config = read_settings_config()
    cycle_interval = worker_scheduler_interval(settings_config)
    heartbeat_required = _heartbeat_confirmation_required()
    heartbeat_healthy = (not heartbeat_required or (
        heartbeat.get("pid") == status.get("worker_pid")
        and type(at) in (int, float) and math.isfinite(at)
        and 0 <= time.time() - at <= heartbeat_freshness_seconds()
    ))
    if (not isinstance(status.get("worker_pid"), int)
            or worker.get("pid") != status.get("worker_pid") or type(cycles) is not int
            or type(checked) not in (int, float) or not math.isfinite(checked)
            or not 0 <= time.time() - checked <= max(300, cycle_interval + 120)
            or not heartbeat_healthy
            or not enabled_feeds_healthy(worker, read_settings_config())):
        if "observation_started" in pending:
            for key in ("observation_started", "observed_worker_pid", "first_cycle", "last_observed_cycle"):
                pending.pop(key, None)
            write_json("restart-confirmation.json", pending)
        return
    if (pending.get("observed_worker_pid") != status.get("worker_pid")
            or cycles < pending.get("last_observed_cycle", cycles)):
        pending.update(observed_worker_pid=status.get("worker_pid"), first_cycle=cycles,
                       last_observed_cycle=cycles, observation_started=time.monotonic())
        write_json("restart-confirmation.json", pending)
        return
    cycle_advanced = cycles > pending.get("last_observed_cycle", pending.get("first_cycle", cycles))
    if cycle_advanced:
        pending["last_observed_cycle"] = cycles
        write_json("restart-confirmation.json", pending)
    if (not cycle_advanced
            or time.monotonic() - pending["observation_started"] < INSTALLED_OBSERVATION_SECONDS):
        return
    write_json("update-status.json", {
        "state": "complete", "stage": "installed_restart",
        "request_id": pending.get("request_id"),
        "version": pending.get("version"), "commit": pending.get("commit"),
        "at": time.time(), "result": "Installed bootstrap restarted and is healthy",
    })
    (RUNTIME / "restart-confirmation.json").unlink(missing_ok=True)
    logging.info("Installed bootstrap restart confirmed: %s", pending.get("version"))


def _heartbeat_confirmation_required():
    """Read the setting with the fixed launcher's stdlib reader for old checkouts."""
    config = read_json("service-config.json")
    modules = config.get("modules", {})
    return not (isinstance(modules, dict) and modules.get("heartbeat") is False)


def recover_installed_restart(reason):
    pending = read_json("restart-confirmation.json")
    if not pending or ROOT != SOURCE_ROOT:
        return False
    backup = RUNTIME / "bootstrap-backup.py"
    target = SOURCE_ROOT / "run_homelab.py"
    contents = backup.read_bytes()
    compile(contents, str(backup), "exec")
    previous = allowed_release(pending["previous_runtime"])
    temporary = target.with_name(".run_homelab-recovery.tmp")
    with temporary.open("wb") as stream:
        stream.write(contents)
        stream.flush()
        os.fsync(stream.fileno())
    os.chmod(temporary, target.stat().st_mode & 0o777)
    os.replace(temporary, target)
    write_json("active-release.json", {"path": str(previous)})
    write_json("active-bootstrap.json", {
        "path": str(SOURCE_ROOT), "version": pending.get("previous_bootstrap_version"),
        "commit": pending.get("previous_bootstrap_commit"),
    })
    write_json("rejected-release.json", {"path": pending.get("candidate")})
    write_json("update-status.json", {
        "state": "rolled_back", "stage": "installed_restart",
        "request_id": pending.get("request_id"),
        "error_code": "INSTALLED_STARTUP_FAILED", "reason": reason,
        "version": pending.get("version"), "at": time.time(),
    })
    (RUNTIME / "restart-confirmation.json").unlink(missing_ok=True)
    logging.error("INSTALLED_STARTUP_FAILED: %s; restored previous bootstrap", reason)
    return True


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
    settings_config = read_settings_config()
    configured_interval = max_enabled_feed_interval(settings_config)
    # A failed first feed cycle can delay the first success by one full interval;
    # the new worker then needs another interval to prove it advances.
    confirmation_timeout = max(STARTUP_TIMEOUT_SECONDS, 2 * configured_interval + 600)
    stable_since = None
    stable_key = None
    confirmed = False
    ready_callback_sent = False
    observed_cycles = None
    validating_runtime = read_json("runtime-validation.json").get("candidate") == str(release)
    require_feeds = on_ready is not None or validating_runtime
    startup_timeout = confirmation_timeout if require_feeds else STARTUP_TIMEOUT_SECONDS
    paused_since = None
    paused_total = 0
    try:
        while not STOP.is_set() and process.poll() is None:
            status = read_json("supervisor-ready.json")
            current_time = time.monotonic()
            if status.get("state") == "paused":
                if paused_since is None:
                    paused_since = current_time
            elif paused_since is not None:
                paused_total += current_time - paused_since
                paused_since = None
            active_elapsed = current_time - started - paused_total
            if paused_since is not None:
                active_elapsed -= current_time - paused_since
            is_ready, key = ready_for(process, status, require_feeds=require_feeds)
            if is_ready:
                health = read_json("worker-health.json")
                cycles = health.get("cycles") if health.get("pid") == key[1] else None
                advanced = (type(cycles) is int and type(observed_cycles) is int
                            and cycles > observed_cycles)
                if (stable_key != key or (type(cycles) is int and type(observed_cycles) is int
                                          and cycles < observed_cycles)):
                    stable_key = key
                    stable_since = time.monotonic()
                    advanced = False
                observed_cycles = cycles
                if (stable_since is not None and time.monotonic() - stable_since >= READY_STABILITY_SECONDS
                        # Bootstrap handoffs have their own progress observation
                        # in the temporary updater; do not require an extra cycle.
                        and (not validating_runtime or advanced)):
                    confirmed = True
                    if read_json("runtime-validation.json").get("candidate") == str(release):
                        (RUNTIME / "runtime-validation.json").unlink(missing_ok=True)
                    if on_ready and not ready_callback_sent:
                        on_ready(status)
                        ready_callback_sent = True
            else:
                stable_key = None
                stable_since = None
                observed_cycles = None
            confirm_installed_restart(release, status if is_ready else {})
            if not confirmed and active_elapsed > startup_timeout:
                logging.error("Runtime did not complete startup within %ss", startup_timeout)
                stop_process(process)
                break
            pending_restart = read_json("restart-confirmation.json")
            if (ROOT == SOURCE_ROOT and pending_restart.get("candidate") == str(release)
                    and active_elapsed > confirmation_timeout):
                logging.error("Installed restart failed its heartbeat confirmation deadline")
                stop_process(process)
                break
            STOP.wait(1)
    except Exception:
        stop_process(process)
        raise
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
            "state": "validating_candidate", "stage": "candidate_validation",
            "request_id": read_json("pending-bootstrap-update.json").get("request_id"),
            "version": status.get("runtime_version"),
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
        restart_pending = read_json("restart-confirmation.json")
        if (ROOT == SOURCE_ROOT and restart_pending
                and restart_pending.get("candidate") != str(release)):
            write_json("update-status.json", {
                "state": "failed", "stage": "installed_restart",
                "error_code": "RESTART_TARGET_MISMATCH",
                "reason": "Selected recovery runtime differs from the pending update",
                "version": restart_pending.get("version"),
                "request_id": restart_pending.get("request_id"), "at": time.time(),
            })
            (RUNTIME / "restart-confirmation.json").unlink(missing_ok=True)
            logging.error("RESTART_TARGET_MISMATCH: keeping recovered runtime %s", release)
        callback = candidate_ready_callback(
            token, release, current, previous_bootstrap
        ) if token else None
        supervisor_started = time.monotonic()
        try:
            return_code, confirmed = run_supervisor(
                key_path, release, callback, handoff_token=token
            )
        except Exception:
            logging.exception("Could not start managed runtime from %s", release)
            pending_restart = read_json("restart-confirmation.json")
            if ROOT == SOURCE_ROOT and pending_restart.get("candidate") == str(release):
                if recover_installed_restart("Could not start installed runtime"):
                    os.execv(sys.executable, [sys.executable, str(SOURCE_ROOT / "run_homelab.py"), str(key_path)])
            if not token:
                restore_previous(current, release, "Runtime could not start")
            return "failed", {"release": str(release), "reason": "Runtime could not start"}

        if token and callback and read_json(f"bootstrap-ready-{token}.json").get("token") == token:
            token = None
        if STOP.is_set():
            return "stopped", {}
        pending_restart = read_json("restart-confirmation.json")
        if ROOT == SOURCE_ROOT and pending_restart.get("candidate") == str(release):
            if recover_installed_restart("Runtime exited or did not confirm its heartbeat"):
                os.execv(sys.executable, [sys.executable, str(SOURCE_ROOT / "run_homelab.py"), str(key_path)])
        if return_code == RUNTIME_UPDATE_EXIT:
            restart_failures = 0
            continue
        if return_code == BOOTSTRAP_UPDATE_EXIT:
            return "bootstrap_update", read_json("pending-bootstrap-update.json")
        if token:
            return "candidate_failed", {
                "release": str(release), "reason": "Candidate failed before the handoff readiness check",
            }
        runtime_seconds = time.monotonic() - supervisor_started
        # A stalled supervisor may take many minutes to reach its failure limit.
        # Elapsed time alone must not erase repeated abnormal-exit history.
        if return_code == 0 and runtime_seconds >= 300:
            restart_failures = 0
        if not confirmed:
            if restore_previous(current, release, "Runtime failed its startup readiness window"):
                restart_failures = 0
        restart_failures += 1
        if confirmed and restart_failures >= SUPERVISOR_FAILURE_LIMIT:
            restore_previous(current, release, "Runtime exited repeatedly after becoming ready")
            restart_failures = 0
        delay = min(MAX_RETRY_SECONDS, 2 ** min(restart_failures, 6))
        logging.error("Runtime exited (%s); retrying in %ss", return_code, delay)
        STOP.wait(delay)
    return "stopped", {}


def rollback_bootstrap_transition(candidate, reason):
    failure = read_json("update-status.json")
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
        "reason": failure.get("reason", reason),
        "error_code": failure.get("error_code", "UPDATE_HELPER_FAILED"),
        "stage": failure.get("stage", "candidate_validation"),
        "version": failure.get("version"), "request_id": failure.get("request_id"),
        "at": time.time(),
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


def run_bootstrap_loop(args, key_path, parser):
    retry_attempt = 0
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
        except Exception:
            if args.handoff_token:
                logging.exception("Candidate bootstrap failed before readiness")
                return 1
            retry_attempt += 1
            delay = min(MAX_RETRY_SECONDS, 2 ** min(retry_attempt, 6))
            logging.exception("Bootstrap runtime loop failed; retrying in %ss", delay)
            STOP.wait(delay)
            continue
        if outcome == "bootstrap_update":
            if handoff_to_candidate(key_path, details):
                return 0
            if STOP.is_set():
                return 0
            args.initial_release = None
            args.handoff_token = None
            retry_attempt = 0
            delay = 5
        elif outcome in {"failed", "candidate_failed"}:
            logging.error("Bootstrap stopped: %s", details)
            if args.handoff_token:
                return 1
            retry_attempt += 1
            delay = min(MAX_RETRY_SECONDS, 2 ** min(retry_attempt, 6))
            logging.error("Keeping bootstrap alive and retrying in %ss", delay)
        elif outcome == "stopped" or STOP.is_set():
            return 0
        else:
            retry_attempt += 1
            delay = min(MAX_RETRY_SECONDS, 2 ** min(retry_attempt, 6))
            logging.error("Unexpected runtime outcome %s; retrying in %ss", outcome, delay)
        STOP.wait(delay)
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("firebase_key", type=Path)
    parser.add_argument("--initial-release", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--handoff-token", help=argparse.SUPPRESS)
    parser.add_argument("--previous-bootstrap", type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    key_path = args.firebase_key.resolve()
    if args.initial_release:
        args.initial_release = allowed_release(args.initial_release)
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    while not STOP.is_set():
        try:
            key_ready = key_path.is_file() and not (key_path.stat().st_mode & 0o077)
        except OSError:
            key_ready = False
        if key_ready:
            break
        logging.error("Firebase Admin key is missing or not restricted to the service user; retrying in 30s")
        STOP.wait(30)
    if STOP.is_set():
        return 0

    while not STOP.is_set():
        try:
            RUNTIME.mkdir(mode=0o700, parents=True, exist_ok=True)
            configure_bootstrap_logging()
            break
        except OSError:
            logging.exception("Checker runtime directory is unavailable; retrying in 30s")
            STOP.wait(30)
    if STOP.is_set():
        return 0
    pending_restart = read_json("restart-confirmation.json")
    if ROOT == SOURCE_ROOT and pending_restart:
        for key in ("observation_started", "observed_worker_pid", "first_cycle", "last_observed_cycle"):
            pending_restart.pop(key, None)
        configured_interval = max_enabled_feed_interval(read_settings_config())
        pending_restart.update(validation_started_at=time.time(),
                               deadline=time.time() + max(STARTUP_TIMEOUT_SECONDS, 2 * configured_interval + 600))
        write_json("restart-confirmation.json", pending_restart)
        logging.info("Checking installed restart for %s", pending_restart.get("version"))
    return run_bootstrap_loop(args, key_path, parser)


if __name__ == "__main__":
    os.umask(0o077)
    raise SystemExit(main())

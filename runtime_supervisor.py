"""Versioned supervisor for the Channel i checker worker and managed releases."""

import ast
import hashlib
import json
import logging
import math
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from runtime_control import (
    IST, RUNTIME, audit_event, cleanup_exports, configure_logging, log_operation_error, normalize_service_config,
    persistent_host_id, read_json, scheduler_interval, service_config, write_json,
    write_service_config,
)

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
POWER_MAILBOX_RETRY_BASE_SECONDS = 15
POWER_MAILBOX_RETRY_MAX_SECONDS = 300
LOG_CLEANUP_INTERVAL_SECONDS = 3600
LOG_CLEANUP_RETRY_SECONDS = 60


def next_log_cleanup_deadline(last_sweep_at, *, now_wall=None, now_monotonic=None):
    now_wall = time.time() if now_wall is None else now_wall
    now_monotonic = time.monotonic() if now_monotonic is None else now_monotonic
    if type(last_sweep_at) not in (int, float) or not math.isfinite(last_sweep_at):
        return now_monotonic
    if last_sweep_at > now_wall:
        return now_monotonic
    delay = max(0, last_sweep_at + LOG_CLEANUP_INTERVAL_SECONDS - now_wall)
    return now_monotonic + delay


def log_cleanup_due(cleanup_pending, now, next_sweep, next_retry):
    return now >= next_retry and (cleanup_pending or now >= next_sweep)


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


def _timestamp_seconds(value):
    if isinstance(value, datetime):
        return (value if value.tzinfo else value.replace(tzinfo=timezone.utc)).timestamp()
    if isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
            return (parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)).timestamp()
        except ValueError:
            return None
    if type(value) in (int, float) and math.isfinite(value):
        return float(value)
    return None


def _audit_time(value):
    seconds = _timestamp_seconds(value)
    if seconds is None:
        return None
    return datetime.fromtimestamp(seconds, IST).isoformat(timespec="seconds") + " IST"


class PowerController:
    """Supervisor-owned low-frequency controller that remains alive while paused."""

    def __init__(self, key_path):
        self.key_path = Path(key_path)
        saved = read_json("power-state.json")
        self.has_local_state = bool(saved)
        self.local_sync_pending = saved.get("sync_pending") is True
        self.cleanup_lock = threading.RLock()
        self.config_sync_pending = read_json("service-config-sync.json").get("pending") is True
        saved_generation = saved.get("cleanup_generation", 0)
        self.cleanup_generation = saved_generation if type(saved_generation) is int and saved_generation >= 0 else 0
        saved_mode = saved.get("mode")
        if not isinstance(saved_mode, str) or saved_mode not in {"active", "paused"}:
            saved_mode = "active"
        self.mode = "paused" if self.local_sync_pending or self.config_sync_pending else saved_mode
        self.resume_at = _timestamp_seconds(saved.get("resume_at"))
        self.request_id = saved.get("request_id")
        self.cleanup_pending = saved.get("cleanup_pending") is True
        self.client = None
        self.ref = None
        self.next_poll = 0
        self.failures = 0
        self.last_transition = None

    def _connect(self):
        if self.ref is not None:
            return
        from checker_status import mailbox, mailbox_ref
        self.client, _ = mailbox(self.key_path, "checker-status")
        self.ref = mailbox_ref(self.client, "power")

    def _save_local(self):
        with self.cleanup_lock:
            write_json("power-state.json", {
                "mode": self.mode,
                "resume_at": self.resume_at,
                "request_id": self.request_id,
                "cleanup_pending": self.cleanup_pending,
                "cleanup_generation": self.cleanup_generation,
                "sync_pending": False,
                "at": time.time(),
            })
        self.has_local_state = True
        self.local_sync_pending = False

    def _save_local_intent(self, mode, resume_at, request_id):
        with self.cleanup_lock:
            write_json("power-state.json", {
                "mode": mode,
                "resume_at": resume_at,
                "request_id": request_id,
                "cleanup_pending": self.cleanup_pending,
                "cleanup_generation": self.cleanup_generation,
                "sync_pending": True,
                "at": time.time(),
            })
        self.has_local_state = True
        self.local_sync_pending = True

    def cleanup_state(self):
        with self.cleanup_lock:
            return self.cleanup_pending, self.cleanup_generation

    def queue_cleanup(self):
        with self.cleanup_lock:
            if not self.cleanup_pending:
                self.cleanup_generation += 1
            self.cleanup_pending = True
            return self.cleanup_generation

    def _set_mode(self, mode, resume_at=None, request_id=None, *, cleanup_on_resume=False):
        with self.cleanup_lock:
            previous = self.mode
            self.mode = mode
            self.resume_at = resume_at
            if mode == "paused":
                # A sweep belongs to an explicit force-resume session. If that
                # session is paused again, wait for the next explicit power on.
                if previous != "paused" or self.cleanup_pending:
                    self.cleanup_generation += 1
                self.cleanup_pending = False
            elif previous == "paused" and mode == "active" and cleanup_on_resume:
                self.queue_cleanup()
        if request_id is not None:
            self.request_id = request_id
        if previous != mode:
            self.last_transition = "paused" if mode == "paused" else "resumed"
            logging.info("Power controller changed from %s to %s", previous, mode)
        else:
            self.last_transition = None
        self._save_local()

    def _schedule_next_poll(self, config, now_seconds):
        deadlines = [self.resume_at] if self.mode == "paused" else []
        deadlines.extend(config["module_resume_at"].values())
        delays = [config["cadences"]["power_mailbox"]]
        delays.extend(max(0, deadline - now_seconds) for deadline in deadlines
                      if deadline is not None)
        self.next_poll = time.monotonic() + min(delays)

    def _respond_to_status_request(self):
        """Publish effective local supervisor state for a laptop status query."""
        try:
            from checker_status import RPC_OPTIONS
            from google.cloud.firestore import SERVER_TIMESTAMP

            snapshot = self.ref.get(**RPC_OPTIONS)
            data = snapshot.to_dict() or {}
            request_id = data.get("status_request_id")
            if (not snapshot.exists or not request_id
                    or data.get("status_response_request_id") == request_id):
                return
            config = service_config()
            response = {
                "desired_state": data.get("desired_state", "active"),
                "applied_state": self.mode,
                "resume_at": data.get("resume_at"),
                "power_resume_after_seconds": data.get("power_resume_after_seconds"),
                "modules": config["modules"],
                "cadences": config["cadences"],
                "module_resume_at": data.get("module_resume_at", {}),
                "module_resume_after_seconds": data.get("module_resume_after_seconds", {}),
                "request_id": data.get("request_id"),
                "applied_request_id": data.get("applied_request_id"),
            }
            self.ref.update(
                {
                    "status_response_request_id": request_id,
                    "status_responded_at": SERVER_TIMESTAMP,
                    "status_response": response,
                },
                option=self.client.write_option(last_update_time=snapshot.update_time),
                **RPC_OPTIONS,
            )
        except Exception as error:
            log_operation_error("publish live power status reply", error,
                                level=logging.INFO)

    def poll(self, *, force=False):
        cadence = service_config()["cadences"]["power_mailbox"]
        if not force and time.monotonic() < self.next_poll:
            return {"transition": None, "config_changed": False}
        self.next_poll = time.monotonic() + cadence
        try:
            self._connect()
            from checker_status import RPC_OPTIONS
            snapshot = self.ref.get(**RPC_OPTIONS)
        except Exception as error:
            self.failures += 1
            delay = min(
                POWER_MAILBOX_RETRY_MAX_SECONDS,
                POWER_MAILBOX_RETRY_BASE_SECONDS * (2 ** min(self.failures - 1, 5)),
            )
            self.next_poll = time.monotonic() + delay
            log_operation_error("read Home Lab power mailbox", error,
                                applied_mode=self.mode, retry_in_seconds=delay)
            return {"transition": None, "config_changed": False}
        self.failures = 0

        data = snapshot.to_dict() or {}
        if not snapshot.exists:
            if not self.has_local_state:
                self._set_mode("active")
            return {"transition": None, "config_changed": False}

        server_now = snapshot.read_time or datetime.now(timezone.utc)
        server_now = server_now if server_now.tzinfo else server_now.replace(tzinfo=timezone.utc)
        now_seconds = server_now.timestamp()
        desired = data.get("desired_state", self.mode)
        if not isinstance(desired, str) or desired not in {"active", "paused"}:
            desired = self.mode
        resume_at = _timestamp_seconds(data.get("resume_at"))
        updates = {}
        duration = data.get("power_resume_after_seconds")
        if desired == "paused" and resume_at is None and type(duration) is int and 15 <= duration <= 30 * 86400:
            resume_at = now_seconds + duration
            updates["resume_at"] = datetime.fromtimestamp(resume_at, timezone.utc)
            updates["power_resume_after_seconds"] = None
        elif desired == "paused" and duration is not None:
            updates["power_resume_after_seconds"] = None
        if desired == "active":
            resume_at = None
            if data.get("resume_at") is not None or data.get("power_resume_after_seconds") is not None:
                updates.update(resume_at=None, power_resume_after_seconds=None)
        elif data.get("resume_at") is not None and _timestamp_seconds(data.get("resume_at")) is None:
            # Keep a malformed pause safely paused, but remove the unusable timer so
            # status and future edits do not keep carrying invalid timestamp data.
            updates["resume_at"] = None
        expired_pause = desired == "paused" and resume_at is not None and resume_at <= now_seconds
        expired_power_resume_at = resume_at if expired_pause else None
        if expired_pause:
            desired, resume_at = "active", None
            updates.update(desired_state="active", resume_at=None,
                           power_resume_after_seconds=None)

        cadences = data.get("cadences", {})
        modules = data.get("modules", {})
        module_resume_at = data.get("module_resume_at", {})
        module_resume_after = data.get("module_resume_after_seconds", {})
        cadences = dict(cadences) if isinstance(cadences, dict) else {}
        modules = dict(modules) if isinstance(modules, dict) else {}
        module_resume_at = dict(module_resume_at) if isinstance(module_resume_at, dict) else {}
        module_resume_after = dict(module_resume_after) if isinstance(module_resume_after, dict) else {}
        expired_module_timers = {
            name: value for name, value in module_resume_at.items()
            if name in modules and modules.get(name) is False
            and (timer := _timestamp_seconds(value)) is not None
            and timer <= now_seconds
        }
        for name, seconds in module_resume_after.items():
            if (name in modules and modules[name] is False and type(seconds) is int
                    and 15 <= seconds <= 30 * 86400 and name not in module_resume_at):
                module_resume_at[name] = datetime.fromtimestamp(now_seconds + seconds, timezone.utc)
        if module_resume_after:
            updates["module_resume_after_seconds"] = {}

        raw_config = {"cadences": cadences, "modules": modules,
                      "module_resume_at": module_resume_at}
        config = normalize_service_config(raw_config, now=now_seconds)
        previous_config = service_config()
        config_changed = config != previous_config
        if config_changed:
            # The remote document is authoritative. Persist a local gate before
            # acknowledging it so a crash cannot restart with stale module flags.
            self.config_sync_pending = True
            write_json("service-config-sync.json", {"pending": True, "at": time.time()})
        stored_resume_at = _timestamp_seconds(data.get("resume_at"))
        if (data.get("desired_state", "active") != desired
                or (stored_resume_at is None) != (resume_at is None)
                or (stored_resume_at is not None and resume_at is not None
                    and abs(stored_resume_at - resume_at) > 1)):
            updates.update(
                desired_state=desired,
                resume_at=(datetime.fromtimestamp(resume_at, timezone.utc)
                           if resume_at is not None else None),
            )
        normalized_timers = {
            name: datetime.fromtimestamp(at, timezone.utc)
            for name, at in config["module_resume_at"].items()
        }
        raw_timer_seconds = {name: _timestamp_seconds(at) for name, at in module_resume_at.items()}
        timers_changed = (
            set(raw_timer_seconds) != set(config["module_resume_at"])
            or any(abs(raw_timer_seconds.get(name, 0) - at) > 1
                   for name, at in config["module_resume_at"].items())
        )
        if (data.get("cadences") != config["cadences"]
                or data.get("modules") != config["modules"] or timers_changed
                or module_resume_after):
            updates.update(cadences=config["cadences"], modules=config["modules"],
                           module_resume_at=normalized_timers,
                           module_resume_after_seconds={})
        request_id = data.get("request_id")
        new_command = bool(request_id and request_id != data.get("applied_request_id"))
        if new_command:
            updates.update(applied_request_id=request_id, applied_at=server_now)
        forced_resume = (
            self.mode == "paused" and desired == "active"
            and data.get("forced_resume_cleanup_pending") is True
        )
        if forced_resume:
            # Persist the pending sweep locally before acknowledging its cloud marker.
            # A process restart between these writes must still perform the cleanup.
            self.queue_cleanup()
            updates["forced_resume_cleanup_pending"] = False
        elif desired == "active" and data.get("forced_resume_cleanup_pending") is True:
            # A power-on request received while already active needs no resume sweep.
            updates["forced_resume_cleanup_pending"] = False
        if data.get("applied_state") != desired:
            updates.update(applied_state=desired, applied_at=server_now)
        mode_or_timer_changed = desired != self.mode or resume_at != self.resume_at
        if mode_or_timer_changed:
            self._save_local_intent(desired, resume_at if desired == "paused" else None,
                                    request_id)
        if updates:
            try:
                self.ref.update(
                    updates,
                    option=self.client.write_option(last_update_time=snapshot.update_time),
                    **RPC_OPTIONS,
                )
            except Exception as error:
                # A newer command wins; the next scheduled read applies it.
                log_operation_error("acknowledge Home Lab power command", error,
                                    level=logging.INFO)
                self.failures += 1
                self.next_poll = time.monotonic() + min(
                    POWER_MAILBOX_RETRY_MAX_SECONDS,
                    POWER_MAILBOX_RETRY_BASE_SECONDS * (2 ** min(self.failures - 1, 5)),
                )
                return {"transition": None, "config_changed": False,
                        "previous_mode": self.mode}

        if config_changed:
            # This state was normalized against Firestore's read time. Do not
            # re-expire a server-future timer against a skewed local clock.
            write_service_config(config, expire_timers=False)
            self.next_poll = time.monotonic() + config["cadences"]["power_mailbox"]
        if self.config_sync_pending:
            write_json("service-config-sync.json", {"pending": False, "at": time.time()})
            self.config_sync_pending = False
        previous_mode = self.mode
        last_control = data.get("last_control", {})
        last_control = last_control if isinstance(last_control, dict) else {}
        self._set_mode(desired, resume_at if desired == "paused" else None, request_id,
                       cleanup_on_resume=forced_resume)
        self._schedule_next_poll(config, now_seconds)
        if new_command:
            event = {
                "request_id": request_id,
                "kind": last_control.get("kind"),
                "action": last_control.get("action"),
                "target": last_control.get("target"),
                "desired_state": desired,
            }
            duration = last_control.get("duration_seconds")
            if type(duration) is int:
                event["duration_seconds"] = duration
            cadence_seconds = last_control.get("seconds")
            if type(cadence_seconds) is int:
                event["cadence_seconds"] = cadence_seconds
            target = last_control.get("target")
            scheduled_resume = (resume_at if last_control.get("kind") == "power"
                                else module_resume_at.get(target))
            if scheduled_resume is not None:
                event["scheduled_resume_at"] = _audit_time(scheduled_resume)
            audit_event("power_control_applied", **event)
        for name, timer in expired_module_timers.items():
            audit_event(
                "module_timer_expired", module=name, action="on",
                scheduled_resume_at=_audit_time(timer), master_state=desired,
            )
        if expired_power_resume_at is not None:
            audit_event(
                "power_timer_expired",
                scheduled_resume_at=_audit_time(expired_power_resume_at),
                state=desired,
            )
        if self.last_transition:
            audit_event("power_state_changed", state=desired, request_id=request_id)
        self._respond_to_status_request()
        return {"transition": self.last_transition, "config_changed": config_changed,
                "previous_mode": previous_mode}

    def clear_cleanup_pending(self, generation=None):
        with self.cleanup_lock:
            if self.cleanup_pending and (generation is None or generation == self.cleanup_generation):
                self.cleanup_pending = False
                self._save_local()


def cleanup_after_resume(power, generation=None):
    """Sweep expired private log exports once after a master pause ends."""
    pending, current_generation = power.cleanup_state()
    generation = current_generation if generation is None else generation
    if not pending or power.client is None or generation != current_generation:
        return False
    if cleanup_exports(
            power.client,
            should_continue=lambda: power.mode == "active",
            commit_lock=power.cleanup_lock,
    ) is not True:
        return False
    power.clear_cleanup_pending(generation)
    return True


def start_log_cleanup(power, generation=None):
    """Run scheduled or force-resume cleanup without blocking worker supervision."""
    outcome = {"success": False, "cancelled": False, "completed_at": None}

    def run():
        try:
            if generation is None:
                if power.client is not None:
                    result = cleanup_exports(
                        power.client,
                        should_continue=lambda: power.mode == "active",
                        commit_lock=power.cleanup_lock,
                    )
                    outcome["success"] = result is True
                    outcome["cancelled"] = result is None
            else:
                outcome["success"] = cleanup_after_resume(power, generation)
        except Exception as error:
            log_operation_error("clean retained Checker logs", error,
                                level=logging.WARNING)
        finally:
            outcome["completed_at"] = time.time()

    thread = threading.Thread(target=run, name="checker-log-cleanup", daemon=True)
    thread.cleanup_outcome = outcome
    thread.cleanup_generation = generation
    thread.start()
    return thread


def start_resume_cleanup(power):
    """Start the immediate sweep attached to an explicit force-resume."""
    _pending, generation = power.cleanup_state()
    return start_log_cleanup(power, generation)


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

    power = PowerController(sys.argv[1])
    initial_power = power.poll(force=True)
    pending_power_transition = initial_power.get("transition")
    worker = None
    checker_schedule = read_json("checker-update-schedule.json")
    last_checker_update = checker_schedule.get("last_attempt_at")
    last_checker_update = float(last_checker_update) if type(last_checker_update) in (int, float) else None
    checker_rate_limit_until = checker_schedule.get("rate_limit_until")
    checker_rate_limit_until = (float(checker_rate_limit_until)
                                if type(checker_rate_limit_until) in (int, float) else 0)
    initial_services = service_config()
    last_update_cadence = initial_services["cadences"]["checker_updates"]
    next_update = (
        time.monotonic() + max(0, max(
            last_checker_update + last_update_cadence if last_checker_update is not None else 0,
            checker_rate_limit_until,
        ) - time.time())
    )
    last_checker_updates_enabled = initial_services["modules"]["checker_updates"]
    failures = 0
    startup = time.monotonic()
    cleanup_schedule = read_json("log-cleanup-schedule.json")
    next_cleanup_sweep = next_log_cleanup_deadline(cleanup_schedule.get("last_sweep_at"))
    next_cleanup_retry = 0
    cleanup_thread = None
    cleanup_thread_generation = None
    services_were_paused = False
    stable_since = None
    ready_worker_pid = None
    observed_worker_cycle = None
    offline_published = False
    next_offline_retry = 0
    offline_publish_failures = 0
    try:
        while not stop.is_set():
            if not bootstrap_alive():
                logging.error("Bootstrap exited; stopping its supervised polling worker")
                return 1
            transition = pending_power_transition
            pending_power_transition = None
            if transition is None:
                polled = power.poll()
                transition = polled.get("transition")

            raw_service_config = read_json("service-config.json")
            normalized_service_config = normalize_service_config(
                raw_service_config, expire_timers=False,
            )
            if raw_service_config != normalized_service_config:
                write_service_config(normalized_service_config, expire_timers=False)

            if power.mode == "paused" or power.config_sync_pending:
                if worker is not None:
                    stop_worker(worker)
                    worker = None
                    stable_since = None
                    ready_worker_pid = None
                    observed_worker_cycle = None
                    startup = time.monotonic()
                    (RUNTIME / "restart-worker").unlink(missing_ok=True)
                    for marker in ("worker-ready.json", "worker-health.json"):
                        (RUNTIME / marker).unlink(missing_ok=True)
                if (not offline_published and power.client is not None
                        and time.monotonic() >= next_offline_retry):
                    try:
                        from checker_status import heartbeat_retry_delay, publish_heartbeat
                        offline_published = publish_heartbeat(
                            power.client, persistent_host_id(), {}, force_offline=True, retire=True,
                        )
                        if offline_published:
                            offline_publish_failures = 0
                        else:
                            offline_publish_failures += 1
                            log_operation_error(
                                "publish paused Home Lab heartbeat",
                                RuntimeError("heartbeat retirement contention"),
                                attempt=offline_publish_failures,
                                retry_in_seconds=heartbeat_retry_delay(offline_publish_failures),
                            )
                    except Exception as error:
                        from checker_status import heartbeat_error_is_transient, heartbeat_retry_delay
                        offline_publish_failures += 1
                        log_operation_error(
                            "publish paused Home Lab heartbeat", error,
                            retryable=heartbeat_error_is_transient(error),
                            attempt=offline_publish_failures,
                        )
                    if not offline_published:
                        from checker_status import heartbeat_retry_delay
                        next_offline_retry = time.monotonic() + heartbeat_retry_delay(
                            offline_publish_failures
                        )
                ready = read_json("supervisor-ready.json")
                if ready.get("pid") != os.getpid() or ready.get("state") != "paused":
                    write_json("supervisor-ready.json", {
                        "pid": os.getpid(), "worker_pid": None, "state": "paused",
                        "ready_at": time.time(),
                        "runtime_version": runtime_meta["version"],
                        "runtime_commit": current[:12],
                        "bootstrap_version": bootstrap_meta["version"],
                        "bootstrap_commit": bootstrap_meta["commit"],
                    })
                services_were_paused = True
                stop.wait(2)
                continue

            if services_were_paused:
                transition = transition or "resumed"
                services_were_paused = False

            if transition == "resumed":
                offline_published = False
                next_offline_retry = 0
                offline_publish_failures = 0
                write_json("supervisor-ready.json", {
                    "pid": os.getpid(), "worker_pid": None, "state": "starting",
                    "ready_at": time.time(),
                    "runtime_version": runtime_meta["version"],
                    "runtime_commit": current[:12],
                    "bootstrap_version": bootstrap_meta["version"],
                    "bootstrap_commit": bootstrap_meta["commit"],
                })
            cleanup_pending, current_cleanup_generation = power.cleanup_state()
            if cleanup_thread is not None and not cleanup_thread.is_alive():
                outcome = cleanup_thread.cleanup_outcome
                thread_generation = cleanup_thread_generation
                cleanup_thread.join()
                cleanup_thread = None
                cleanup_thread_generation = None
                if (thread_generation is not None
                        and thread_generation != current_cleanup_generation):
                    next_cleanup_sweep = time.monotonic()
                    next_cleanup_retry = 0
                elif outcome.get("success"):
                    completed_at = outcome.get("completed_at") or time.time()
                    write_json("log-cleanup-schedule.json", {"last_sweep_at": completed_at})
                    next_cleanup_sweep = next_log_cleanup_deadline(completed_at)
                    next_cleanup_retry = 0
                elif outcome.get("cancelled"):
                    next_cleanup_retry = 0
                else:
                    next_cleanup_retry = time.monotonic() + LOG_CLEANUP_RETRY_SECONDS
            if (cleanup_thread is None and log_cleanup_due(
                    cleanup_pending, time.monotonic(), next_cleanup_sweep, next_cleanup_retry)):
                if power.client is None:
                    next_cleanup_retry = time.monotonic() + 60
                else:
                    try:
                        generation = current_cleanup_generation if cleanup_pending else None
                        cleanup_thread = start_log_cleanup(power, generation)
                        cleanup_thread_generation = cleanup_thread.cleanup_generation
                    except Exception as error:
                        log_operation_error("start Checker log cleanup", error,
                                            retry_in_seconds=LOG_CLEANUP_RETRY_SECONDS)
                        next_cleanup_retry = time.monotonic() + LOG_CLEANUP_RETRY_SECONDS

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
                            "pid": os.getpid(), "worker_pid": worker.pid, "state": "active",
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
            service_config_now = service_config()
            checker_updates_enabled = service_config_now["modules"]["checker_updates"]
            checker_update_cadence = service_config_now["cadences"]["checker_updates"]
            if checker_update_cadence != last_update_cadence:
                last_update_cadence = checker_update_cadence
                due_at = max(
                    last_checker_update + checker_update_cadence if last_checker_update is not None else 0,
                    checker_rate_limit_until,
                )
                next_update = time.monotonic() + max(0, due_at - time.time())
            if checker_updates_enabled and not last_checker_updates_enabled:
                due_at = max(
                    last_checker_update + checker_update_cadence if last_checker_update is not None else 0,
                    checker_rate_limit_until,
                )
                next_update = time.monotonic() + max(0, due_at - time.time())
            last_checker_updates_enabled = checker_updates_enabled
            requested = marker.exists() and checker_updates_enabled
            request_info = read_json("update-request") if requested else {}
            handoff_token = os.environ.get("CHECKER_BOOTSTRAP_HANDOFF_TOKEN")
            handoff_pending = bool(
                handoff_token and (RUNTIME / "bootstrap-transition.json").is_file()
            )
            restart_pending = read_json("restart-confirmation.json")
            handoff_pending = handoff_pending or restart_pending.get("candidate") == str(ROOT)
            if handoff_pending:
                next_update = time.monotonic() + checker_update_cadence
            if (requested and not handoff_pending and stable_since is not None
                    and time.monotonic() - stable_since >= WORKER_STABLE_SECONDS):
                marker.unlink(missing_ok=True)
            if (checker_updates_enabled and stable_since is not None
                    and time.monotonic() - stable_since >= WORKER_STABLE_SECONDS
                    and not handoff_pending
                    and (requested or time.monotonic() >= next_update)):
                last_checker_update = time.time()
                next_update = time.monotonic() + checker_update_cadence
                write_json("checker-update-schedule.json", {
                    "last_attempt_at": last_checker_update,
                    "rate_limit_until": checker_rate_limit_until,
                    "interval_seconds": checker_update_cadence,
                })
                try:
                    trigger = "remote_request" if requested else "hourly"
                    request_id = request_info.get("request_id") if requested else None
                    result = stage_update(current, trigger=trigger, request_id=request_id)
                    checker_rate_limit_until = 0
                    write_json("checker-update-schedule.json", {
                        "last_attempt_at": last_checker_update,
                        "rate_limit_until": checker_rate_limit_until,
                        "interval_seconds": checker_update_cadence,
                    })
                    if result:
                        return BOOTSTRAP_UPDATE_EXIT if result["mode"] == "bootstrap" else RUNTIME_UPDATE_EXIT
                except Exception as error:
                    delay = 0
                    if isinstance(error, HTTPError):
                        from app_versions import github_retry_delay
                        delay = github_retry_delay(error)
                    checker_rate_limit_until = time.time() + delay if delay else 0
                    next_update = time.monotonic() + max(checker_update_cadence, delay)
                    write_json("checker-update-schedule.json", {
                        "last_attempt_at": last_checker_update,
                        "rate_limit_until": checker_rate_limit_until,
                        "interval_seconds": checker_update_cadence,
                    })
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

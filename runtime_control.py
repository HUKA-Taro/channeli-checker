"""Persistent local controls, statistics, rotating logs and private command exports."""
from datetime import datetime, timezone, timedelta, time as datetime_time
from logging.handlers import TimedRotatingFileHandler
from pathlib import Path
from uuid import uuid4
import base64
import json
import logging
import math
import os
import re
import threading
import time
import traceback
import zipfile
import io

RUNTIME = Path(os.environ.get("CHECKER_RUNTIME_DIR", str(Path(__file__).resolve().parent / ".local-checker")))
LOCK = threading.RLock()
FEEDS = {"notices", "placement_company", "internship_company"}
SERVICE_CADENCE_BOUNDS = {
    "power_mailbox": (60, 15, 3600),
    "mailboxes": (15, 15, 3600),
    "heartbeat": (30, 15, 3600),
    "app_versions": (300, 300, 86400),
    "checker_updates": (3600, 300, 86400),
}
SERVICE_MODULES = ("mailboxes", "heartbeat", "app_versions", "checker_updates")
MAX_TIMED_MODULE_SECONDS = 30 * 86400
_AUDIT_LOG_NAME = "checker"
COMMAND_LEASE_SECONDS = 600
MAX_LOG_SOURCE_BYTES = 16 * 1024 * 1024
MAX_LOG_ARCHIVE_BYTES = 8 * 1024 * 1024
LOG_CHUNK_SIZE = 400_000
MAX_LOG_CHUNKS = (4 * ((MAX_LOG_ARCHIVE_BYTES + 2) // 3) + LOG_CHUNK_SIZE - 1) // LOG_CHUNK_SIZE
FEED_INTERVAL_SIDECAR = "feed-intervals.json"
IST = timezone(timedelta(hours=5, minutes=30))
LOG_TIMESTAMP = re.compile(rb"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2},\d{3})( IST)?(?: |$)")
FIRESTORE_TIMESTAMP_FIELDS = {
    "at", "updated_at", "created_at", "expires_at", "requested_at",
    "responded_at", "started_at", "completed_at", "downloaded_at",
    "cleared_at", "expired_at", "last_started_at", "last_cycle_at",
    "checked_at", "retry_until", "last_success", "last_failure",
    "last_push_accepted",
}
_LOG_BEARER = re.compile(r"(?i)(\bBearer\s+)[^\s,;]+")
_LOG_SECRET_FIELD = re.compile(
    r"(?i)(\b(?:private[_-]?key|access[_-]?token|refresh[_-]?token|api[_-]?key|password|secret)\b\s*[:=]\s*)[^\s,;&]+"
)
_LOG_URL_QUERY = re.compile(r"([?&][^=&#\s]+=)[^&#\s]+")
_LOG_ERROR_WINDOW_SECONDS = 60
_LOG_ERROR_LOCK = threading.Lock()
_LOG_ERROR_STATE = {}


def _safe_log_text(value, limit=600):
    text = str(value).replace("\r", " ").replace("\n", " ")
    text = _LOG_BEARER.sub(r"\1[REDACTED]", text)
    text = _LOG_SECRET_FIELD.sub(r"\1[REDACTED]", text)
    text = _LOG_URL_QUERY.sub(r"\1[REDACTED]", text)
    return text[:limit] + ("…" if len(text) > limit else "")


def log_operation_error(operation, error, *, level=logging.WARNING, **context):
    """Log useful failure details without logging request payloads or credentials."""
    safe_operation = _safe_log_text(operation, 100)
    safe_message = _safe_log_text(error)
    details = [
        f"operation={safe_operation}",
        f"error_type={type(error).__name__}",
    ]
    rpc_values = []
    for field in ("code", "details"):
        value = getattr(error, field, None)
        if callable(value):
            try:
                value = value()
            except Exception:
                value = None
        if value not in (None, ""):
            rpc_values.append((field, _safe_log_text(value, 200)))
            details.append(f"rpc_{field}={_safe_log_text(value, 200)}")
    safe_context = tuple(sorted(
        (_safe_log_text(name, 50), _safe_log_text(value, 200))
        for name, value in context.items() if value is not None
    ))
    signature = (safe_operation, type(error).__name__, tuple(rpc_values), safe_message, safe_context)
    now = time.monotonic()
    with _LOG_ERROR_LOCK:
        previous = _LOG_ERROR_STATE.get(signature)
        suppressed = 0
        if previous and now - previous[0] < _LOG_ERROR_WINDOW_SECONDS:
            _LOG_ERROR_STATE[signature] = (previous[0], previous[1] + 1)
            return
        if previous:
            suppressed = previous[1]
        _LOG_ERROR_STATE[signature] = (now, 0)
        if len(_LOG_ERROR_STATE) > 512:
            oldest = sorted(_LOG_ERROR_STATE.items(), key=lambda entry: entry[1][0])
            for key, _value in oldest[:len(_LOG_ERROR_STATE) - 512]:
                _LOG_ERROR_STATE.pop(key, None)
    for name, value in context.items():
        if value is not None:
            details.append(f"{_safe_log_text(name, 50)}={_safe_log_text(value, 200)}")
    details.append(f"message={safe_message}")
    if suppressed:
        details.append(f"repeats_suppressed_last_minute={suppressed}")
    frames = traceback.extract_tb(error.__traceback__) if error.__traceback__ else ()
    if frames:
        stack = " <- ".join(
            f"{Path(frame.filename).name}:{frame.lineno}:{frame.name}"
            for frame in frames[-8:]
        )
        details.append(f"trace={stack}")
    logging.log(level, "Operation error: %s", " ".join(details))


def firestore_timestamp_fields(value, field=None):
    """Store response timestamps as native instants so Firebase renders locally."""
    if isinstance(value, dict):
        return {key: firestore_timestamp_fields(item, key) for key, item in value.items()}
    if isinstance(value, list):
        return [firestore_timestamp_fields(item) for item in value]
    if field not in FIRESTORE_TIMESTAMP_FIELDS:
        return value
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if isinstance(value, (int, float)) and field in {"at", "started_at"}:
        try:
            return datetime.fromtimestamp(value, timezone.utc)
        except (OSError, OverflowError, ValueError):
            return value
    if isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return value
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
    return value


class ISTTimedRotatingFileHandler(TimedRotatingFileHandler):
    """Rotate at midnight IST and use the IST date in the archive suffix."""

    def computeRollover(self, currentTime):
        current = datetime.fromtimestamp(currentTime, IST)
        midnight = datetime.combine(current.date() + timedelta(days=1), datetime_time.min, tzinfo=IST)
        return int(midnight.timestamp())

    def doRollover(self):
        if self.stream:
            self.stream.close()
            self.stream = None
        rotated_at = datetime.fromtimestamp(self.rolloverAt - 1, IST)
        destination = self.baseFilename + "." + rotated_at.strftime(self.suffix)
        if os.path.exists(destination):
            os.remove(destination)
        if os.path.exists(self.baseFilename):
            os.rename(self.baseFilename, destination)
        if self.backupCount > 0:
            for path in self.getFilesToDelete():
                os.remove(path)
        if not self.delay:
            self.stream = self._open()
        self.rolloverAt = self.computeRollover(int(time.time()))


class ISTFormatter(logging.Formatter):
    converter = staticmethod(lambda timestamp: datetime.fromtimestamp(timestamp, IST).timetuple())

    def formatTime(self, record, datefmt=None):
        stamp = datetime.fromtimestamp(record.created, IST)
        return stamp.strftime(datefmt or "%Y-%m-%d %H:%M:%S,%f")[:-3] + " IST"


def _recent_log_tail(data, cutoff):
    """Keep complete timestamped records whose start is in the last 12 hours."""
    kept = []
    include_record = False
    for line in data.splitlines():
        match = LOG_TIMESTAMP.match(line)
        if match:
            try:
                zone = IST if match.group(2) else timezone.utc
                timestamp = datetime.strptime(match.group(1).decode("ascii"), "%Y-%m-%d %H:%M:%S,%f").replace(tzinfo=zone)
                include_record = timestamp >= cutoff
            except ValueError:
                include_record = False
        if include_record:
            kept.append(line)
    return b"\n".join(kept)

def read_json(name, default=None):
    try:
        data = json.loads((RUNTIME / name).read_text())
    except (OSError, ValueError):
        return {} if default is None else default
    if not isinstance(data, dict):
        return {} if default is None else default
    return data

def write_json(name, data):
    RUNTIME.mkdir(parents=True, exist_ok=True)
    with LOCK:
        target = RUNTIME / name
        pending = target.with_suffix(".pending")
        pending.write_text(json.dumps(data, separators=(",", ":")))
        pending.replace(target)

def normalize_settings(saved):
    saved = saved if isinstance(saved, dict) else {}
    saved_interval = saved.get("interval", 5)
    saved_interval = min(saved_interval, 1800) if type(saved_interval) is int and saved_interval >= 1 else 5
    saved_feeds = saved.get("feeds", {})
    if not isinstance(saved_feeds, dict):
        saved_feeds = {}
    feeds = {
        name: value for name, value in saved_feeds.items()
        if name in FEEDS and type(value) is bool
    }
    saved_intervals = saved.get("feed_intervals", {})
    if not isinstance(saved_intervals, dict):
        saved_intervals = {}
    feed_intervals = {
        name: min(value, 1800)
        for name, value in saved_intervals.items()
        if name in FEEDS and type(value) is int and value >= 1
    }
    return {"interval": saved_interval, "feeds": feeds,
            "feed_intervals": feed_intervals}


def _legacy_settings_mirror(config):
    fallback_interval = max(
        [config["interval"], *config["feed_intervals"].values()],
    )
    return {**config, "interval": fallback_interval, "feed_intervals_sidecar": True}


def settings():
    with LOCK:
        saved = read_json("settings.json", {"interval": 5, "feeds": {}})
        sidecar = read_json(FEED_INTERVAL_SIDECAR)
        if (sidecar.get("schema_version") == 1
                and isinstance(sidecar.get("feed_intervals"), dict)
                and type(sidecar.get("default_interval")) is int):
            overrides = sidecar["feed_intervals"]
            if saved.get("feed_intervals_sidecar") is True:
                saved = {**saved, "interval": sidecar["default_interval"],
                         "feed_intervals": overrides}
            else:
                # A v1.1.11 writer removed the marker; accept its shared settings
                # while preserving the per-feed values stored in the sidecar.
                saved = {**normalize_settings(saved), "feed_intervals": overrides}
                write_json(FEED_INTERVAL_SIDECAR, {
                    "schema_version": 1, "default_interval": saved["interval"],
                    "feed_intervals": saved["feed_intervals"],
                })
                write_json("settings.json", _legacy_settings_mirror(saved))
        else:
            saved = normalize_settings(saved)
            if "feed_intervals" in read_json("settings.json", {}):
                # Migrate in-release settings before a rollback can rewrite them.
                write_json(FEED_INTERVAL_SIDECAR, {
                    "schema_version": 1, "default_interval": saved["interval"],
                    "feed_intervals": saved["feed_intervals"],
                })
                write_json("settings.json", _legacy_settings_mirror(saved))
        return normalize_settings(saved)


def write_settings(saved):
    """Persist feed overrides separately so pre-v1.2 runtimes cannot erase them."""
    with LOCK:
        normalized = normalize_settings(saved)
        write_json(FEED_INTERVAL_SIDECAR, {
            "schema_version": 1,
            "default_interval": normalized["interval"],
            "feed_intervals": normalized["feed_intervals"],
        })
        # Older runtimes read this shared interval, so keep their polling at the
        # slowest configured feed rate while preserving the real schedule above.
        write_json("settings.json", _legacy_settings_mirror(normalized))
        return normalized


def normalize_service_config(saved, *, now=None, expire_timers=True):
    """Validate supervisor-controlled cadences, switches and timed resumes."""
    saved = saved if isinstance(saved, dict) else {}
    raw_cadences = saved.get("cadences", {})
    raw_cadences = raw_cadences if isinstance(raw_cadences, dict) else {}
    cadences = {}
    for name, (default, minimum, maximum) in SERVICE_CADENCE_BOUNDS.items():
        value = raw_cadences.get(name, default)
        cadences[name] = value if type(value) is int and minimum <= value <= maximum else default

    raw_modules = saved.get("modules", {})
    raw_modules = raw_modules if isinstance(raw_modules, dict) else {}
    modules = {name: raw_modules.get(name) is not False for name in SERVICE_MODULES}

    current = time.time() if now is None else now
    raw_resumes = saved.get("module_resume_at", {})
    raw_resumes = raw_resumes if isinstance(raw_resumes, dict) else {}
    module_resume_at = {}
    for name, value in raw_resumes.items():
        if name not in SERVICE_MODULES:
            continue
        if isinstance(value, datetime):
            if value.tzinfo is None:
                value = value.replace(tzinfo=timezone.utc)
            timestamp = value.timestamp()
        elif type(value) in (int, float):
            timestamp = float(value)
        elif isinstance(value, str):
            try:
                parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
                timestamp = (parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)).timestamp()
            except ValueError:
                continue
        else:
            continue
        if not math.isfinite(timestamp) or timestamp > current + MAX_TIMED_MODULE_SECONDS:
            continue
        if timestamp <= current:
            if expire_timers:
                modules[name] = True
            else:
                module_resume_at[name] = timestamp
        else:
            module_resume_at[name] = timestamp
    return {"cadences": cadences, "modules": modules, "module_resume_at": module_resume_at}


def service_config():
    # Local reads never expire a timer on their own. The supervisor first
    # refreshes the authoritative Firestore control document at its cadence.
    return normalize_service_config(read_json("service-config.json"), expire_timers=False)


def write_service_config(config, *, expire_timers=True):
    normalized = normalize_service_config(config, expire_timers=expire_timers)
    write_json("service-config.json", normalized)
    return normalized


def service_module_enabled(name):
    return service_config()["modules"].get(name, False)


def service_cadence(name):
    return service_config()["cadences"].get(name, SERVICE_CADENCE_BOUNDS[name][0])


def persistent_host_id():
    saved = read_json("firestore-host.json")
    host_id = saved.get("host_id")
    if isinstance(host_id, str) and len(host_id) == 32 and all(
            char in "0123456789abcdef" for char in host_id):
        return host_id
    host_id = uuid4().hex
    write_json("firestore-host.json", {"host_id": host_id})
    return host_id

def interval():
    return settings().get("interval", 5)

def feed_interval(name):
    config = settings()
    return config.get("feed_intervals", {}).get(name, config.get("interval", 5))


def max_feed_interval(config=None):
    config = config or settings()
    base = config.get("interval", 5)
    overrides = config.get("feed_intervals", {})
    active = [name for name in FEEDS if config.get("feeds", {}).get(name, True)]
    return max((overrides.get(name, base) for name in active), default=base)


def scheduler_interval():
    config = settings()
    active = [name for name in FEEDS if config.get("feeds", {}).get(name, True)]
    if not active:
        return config["interval"]
    intervals = config.get("feed_intervals", {})
    return min(intervals.get(name, config["interval"]) for name in active)

def enabled(name):
    return settings().get("feeds", {}).get(name, True)

def metric(feed, event, amount=1, **fields):
    with LOCK:
        data = read_json("statistics.json")
        row = data.get(feed)
        if not isinstance(row, dict):
            row = {}
        current = row.get(event, 0)
        if type(current) not in (int, float):
            current = 0
        row[event] = current + amount
        row.update(fields)
        data[feed] = row
        write_json("statistics.json", data)

def configure_logging(name="checker"):
    RUNTIME.mkdir(parents=True, exist_ok=True)
    cutoff = time.time() - 7 * 86400
    for prefix in ("checker", "supervisor", "bootstrap"):
        for path in RUNTIME.glob(f"{prefix}.log.*"):
            if path.is_file() and path.stat().st_mtime < cutoff:
                path.unlink()
    for path in RUNTIME.glob("audit*.log.*"):
        if path.is_file() and path.stat().st_mtime < cutoff:
            path.unlink()
    root = logging.getLogger()
    root.setLevel(logging.INFO)
    if not any(isinstance(h, TimedRotatingFileHandler) for h in root.handlers):
        handler = ISTTimedRotatingFileHandler(RUNTIME / f"{name}.log", when="midnight", backupCount=7, utc=True, encoding="utf-8")
        handler.setFormatter(ISTFormatter("%(asctime)s %(levelname)s %(message)s"))
        root.addHandler(handler)
    global _AUDIT_LOG_NAME
    _AUDIT_LOG_NAME = name
    _configure_audit_logging(name)
    logging.getLogger("google").setLevel(logging.WARNING)
    logging.getLogger("urllib3").setLevel(logging.WARNING)


def _configure_audit_logging(name):
    RUNTIME.mkdir(parents=True, exist_ok=True)
    audit = logging.getLogger("checker.audit")
    audit.setLevel(logging.INFO)
    audit.propagate = False
    audit_name = "audit.log" if name == "checker" else f"audit-{name}.log"
    expected_path = os.path.normcase(os.path.abspath(RUNTIME / audit_name))
    matching = None
    for handler in tuple(audit.handlers):
        if not isinstance(handler, TimedRotatingFileHandler):
            continue
        handler_path = os.path.normcase(os.path.abspath(handler.baseFilename))
        if handler_path == expected_path and matching is None:
            matching = handler
        else:
            audit.removeHandler(handler)
            handler.close()
    if matching is None:
        handler = ISTTimedRotatingFileHandler(
            RUNTIME / audit_name, when="midnight", backupCount=7,
            utc=True, encoding="utf-8",
        )
        handler.setFormatter(ISTFormatter("%(asctime)s %(levelname)s %(message)s"))
        audit.addHandler(handler)


def audit_event(event, **fields):
    try:
        audit = logging.getLogger("checker.audit")
        _configure_audit_logging(_AUDIT_LOG_NAME)
        details = json.dumps(fields, sort_keys=True, separators=(",", ":"), default=str)
        audit.info("%s %s", event, details)
    except Exception as error:
        # Audit output must not prevent a poll, mailbox command, or update from running.
        log_operation_error("write Checker audit event", error,
                            level=logging.ERROR, event=event)


def _archive_log_name(path, today):
    """Give each exported log a date and a final .log extension."""
    name = path.name
    for prefix in ("checker", "supervisor", "bootstrap", "audit", "audit-supervisor", "audit-bootstrap"):
        stem = f"{prefix}.log"
        if name == stem:
            date = today
        elif name.startswith(stem + "."):
            date = name[len(stem) + 1:]
        else:
            continue
        label = "checker" if prefix == "checker" else f"checker_{prefix}"
        return f"{label}_{date}.log"
    return name


def serve_commands(key_path, database, stop):
    from checker_status import mailbox_until_available
    client, _ = mailbox_until_available(key_path, database, stop, "remote command mailbox")
    if client is None:
        return
    last_processed = None
    while not stop.is_set():
        interval_seconds = service_cadence("mailboxes")
        elapsed = float("inf") if last_processed is None else time.monotonic() - last_processed
        try:
            if service_module_enabled("mailboxes") and elapsed >= interval_seconds:
                process_commands(client)
                last_processed = time.monotonic()
        except Exception as error:
            log_operation_error("read remote command queue", error,
                                retry_in_seconds=interval_seconds)
            last_processed = time.monotonic()
        remaining = max(0, interval_seconds - elapsed) if service_module_enabled("mailboxes") else 15
        stop.wait(min(15, remaining) if remaining else 0)


def cleanup_exports(client, *, should_continue=None, commit_lock=None):
    if should_continue is not None and not should_continue():
        return None
    options = {'timeout': 10, 'retry': None}
    from google.cloud.firestore import SERVER_TIMESTAMP
    from google.api_core.exceptions import FailedPrecondition
    from checker_status import mailbox_ref
    ref = mailbox_ref(client, "logs")
    mailbox_snapshot = ref.get(**options)
    data = mailbox_snapshot.to_dict() or {}
    result = data.get("result", {})
    completed = data.get("completed_at")
    if (data.get("state") != "complete" or not data.get("chunks_available")
            or not isinstance(completed, datetime)
            or completed > datetime.now(timezone.utc) - timedelta(days=1)):
        return True
    count = result.get("chunks") if isinstance(result, dict) else None
    if type(count) is not int or not 0 <= count <= MAX_LOG_CHUNKS:
        logging.warning("Skipping cleanup of malformed or oversized log export")
        return True
    chunks = ref.collection("chunks")
    snapshots = []
    for index in range(count):
        if should_continue is not None and not should_continue():
            return None
        document = chunks.document(f"{index:04d}")
        snapshot = document.get(**options)
        if snapshot.exists:
            snapshots.append((document, snapshot))
    batch = client.batch()
    for document, snapshot in snapshots:
        batch.update(
            document,
            {"data": "", "expired_at": SERVER_TIMESTAMP},
            option=client.write_option(last_update_time=snapshot.update_time),
        )
    batch.update(
        ref,
        {"chunks_available": False, "export_expired_at": SERVER_TIMESTAMP},
        option=client.write_option(last_update_time=mailbox_snapshot.update_time),
    )
    try:
        if commit_lock is None:
            if should_continue is not None and not should_continue():
                return None
            batch.commit(**options)
        else:
            with commit_lock:
                if should_continue is not None and not should_continue():
                    return None
                batch.commit(**options)
    except FailedPrecondition:
        # A newer request/export won the race. Its mailbox and reused chunks stay intact.
        logging.info("Log export changed during cleanup; preserving the newer mailbox contents")
    return True


def process_commands(client):
    # Only the managed homelab receives commands; local tray instances cannot steal them.
    if os.environ.get("CHECKER_MANAGED") != "1":
        return
    from google.cloud.firestore import SERVER_TIMESTAMP
    from google.api_core.exceptions import FailedPrecondition
    options = {"timeout": 5, "retry": None}
    pending_command_age = timedelta(seconds=service_cadence("mailboxes") + 60)
    from checker_status import mailbox_ref
    for mailbox_name in ("settings", "stats", "worker", "logs"):
        ref = mailbox_ref(client, mailbox_name)
        snapshot = ref.get(**options)
        command = snapshot.to_dict() or {}
        if command.get("state") == "running":
            started = command.get("started_at")
            if not isinstance(started, datetime):
                started = command.get("requested_at")
            if isinstance(started, datetime):
                age = (snapshot.read_time - started).total_seconds()
            else:
                age = -1
            if 0 <= age and age > COMMAND_LEASE_SECONDS:
                try:
                    ref.update(
                        {"state": "failed", "error": "Command execution lease expired"},
                        option=client.write_option(last_update_time=snapshot.update_time), **options,
                    )
                    audit_event("remote_command_lease_expired", mailbox=mailbox_name,
                                request_id=command.get("request_id"))
                except FailedPrecondition:
                    continue
            continue
        if command.get("state") != "pending":
            continue
        request_id = command.get("request_id")
        requested = command.get("requested_at")
        if (not isinstance(requested, datetime)
                or not 0 <= (snapshot.read_time - requested).total_seconds() <= pending_command_age.total_seconds()):
            try:
                ref.update(
                    {"state": "expired"},
                    option=client.write_option(last_update_time=snapshot.update_time), **options,
                )
            except FailedPrecondition:
                pass
            audit_event("remote_command_expired", mailbox=mailbox_name, request_id=request_id)
            continue
        running_write = None
        try:
            running_write = ref.update(
                {"state": "running", "started_at": SERVER_TIMESTAMP},
                option=client.write_option(last_update_time=snapshot.update_time), **options,
            )
            action = command.get("action")
            audit_event("remote_command_started", mailbox=mailbox_name,
                        action=action, request_id=request_id)
            result = {}
            if action == "settings":
                with LOCK:
                    previous_config = settings()
                    config = {"interval": 5, "feeds": {}, "feed_intervals": {}} if command.get("reset") else settings()
                    if "interval" in command:
                        value = command["interval"]
                        if type(value) is not int or not 1 <= value <= 1800:
                            raise ValueError("Polling interval must be 1 to 1800 seconds")
                        config["interval"] = value
                    for name, value in command.get("feeds", {}).items():
                        if name not in FEEDS or type(value) is not bool:
                            raise ValueError("Unknown feed or invalid switch")
                        config.setdefault("feeds", {})[name] = value
                    for name, value in command.get("feed_intervals", {}).items():
                        if name not in FEEDS:
                            raise ValueError("Unknown feed interval")
                        if value is None:
                            config.setdefault("feed_intervals", {}).pop(name, None)
                            continue
                        if type(value) is not int or not 1 <= value <= 1800:
                            raise ValueError("Feed polling interval must be 1 to 1800 seconds")
                        config.setdefault("feed_intervals", {})[name] = value
                    config = write_settings(config)
                    result = config
                changes = {}
                if previous_config.get("interval", 5) != config.get("interval", 5):
                    changes["interval"] = {
                        "from": previous_config.get("interval", 5),
                        "to": config.get("interval", 5),
                    }
                previous_feeds = previous_config.get("feeds", {})
                current_feeds = config.get("feeds", {})
                for feed in sorted(FEEDS):
                    before = previous_feeds.get(feed, True)
                    after = current_feeds.get(feed, True)
                    if before != after:
                        changes.setdefault("feeds", {})[feed] = {"from": before, "to": after}
                previous_feed_intervals = previous_config.get("feed_intervals", {})
                current_feed_intervals = config.get("feed_intervals", {})
                for feed in sorted(FEEDS):
                    before = previous_feed_intervals.get(feed)
                    after = current_feed_intervals.get(feed)
                    if before != after:
                        changes.setdefault("feed_intervals", {})[feed] = {
                            "from": before, "to": after,
                        }
                if changes:
                    audit_event("settings_changed", request_id=request_id, changes=changes)
            elif action == "restart_worker":
                (RUNTIME / "restart-worker").touch(mode=0o600)
                result = {"message": "Worker restart queued"}
                audit_event("worker_restart_queued", request_id=request_id)
            elif action == "stats":
                runtime = read_json('runtime.json')
                if runtime.get('started_at'):
                    runtime['uptime_seconds'] = max(0, int(time.time() - runtime['started_at']))
                result = {"statistics": read_json("statistics.json"), "settings": settings(), "runtime": runtime, "update": read_json("update-status.json")}
            elif action == "logs":
                mode = command.get("range", "recent")
                if mode not in {"recent", "all"}:
                    raise ValueError("Log range must be recent or all")
                files = sorted([
                    *RUNTIME.glob("checker.log*"),
                    *RUNTIME.glob("supervisor.log*"),
                    *RUNTIME.glob("bootstrap.log*"),
                    *RUNTIME.glob("audit*.log*"),
                ])
                cutoff = datetime.now(IST) - timedelta(hours=12)
                retention_cutoff = time.time() - 7 * 86400
                today = datetime.now(IST).date().isoformat()
                archive = io.BytesIO()
                source_bytes = 0
                with zipfile.ZipFile(archive, "w", zipfile.ZIP_DEFLATED) as z:
                    used_names = set()
                    for path in files:
                        if not path.is_file() or path.stat().st_mtime < retention_cutoff:
                            continue
                        remaining = MAX_LOG_SOURCE_BYTES - source_bytes
                        if path.stat().st_size > remaining:
                            raise ValueError("Log export exceeds the 16 MiB source limit; collect logs on the host instead")
                        # Bound the read even if an active file grows after stat().
                        with path.open("rb") as source:
                            data = source.read(remaining + 1)
                        source_bytes += len(data)
                        if source_bytes > MAX_LOG_SOURCE_BYTES:
                            raise ValueError("Log export exceeds the 16 MiB source limit; collect logs on the host instead")
                        if mode == "recent":
                            data = _recent_log_tail(data, cutoff)
                            if not data:
                                continue
                        archive_name = _archive_log_name(path, today)
                        if archive_name in used_names:
                            base, extension = archive_name[:-4], archive_name[-4:]
                            suffix = 2
                            while f"{base}_{suffix}{extension}" in used_names:
                                suffix += 1
                            archive_name = f"{base}_{suffix}{extension}"
                        used_names.add(archive_name)
                        z.writestr(archive_name, data)
                        if archive.tell() > MAX_LOG_ARCHIVE_BYTES:
                            raise ValueError("Log export exceeds the 8 MiB archive limit; collect logs on the host instead")
                if archive.tell() > MAX_LOG_ARCHIVE_BYTES:
                    raise ValueError("Log export exceeds the 8 MiB archive limit; collect logs on the host instead")
                encoded = base64.b64encode(archive.getvalue()).decode("ascii")
                chunks = [encoded[i:i+LOG_CHUNK_SIZE]
                          for i in range(0, len(encoded), LOG_CHUNK_SIZE)]
                chunk_ref = ref.collection("chunks")
                for i in range(int(command.get("previous_chunks", 0))):
                    if i >= len(chunks):
                        chunk_ref.document(f"{i:04d}").set(
                            {"data": "", "cleared_at": SERVER_TIMESTAMP}, merge=True, **options,
                        )
                for i, chunk in enumerate(chunks):
                    chunk_ref.document(f"{i:04d}").set({"data": chunk, "created_at": SERVER_TIMESTAMP, "expires_at": datetime.now(timezone.utc) + timedelta(days=1)}, **options)
                result = {"chunks": len(chunks), "format": "zip/base64", "range": mode}
            else:
                raise ValueError("Unknown command")
            completion = {
                "state": "complete",
                "result": firestore_timestamp_fields(result),
                "completed_at": SERVER_TIMESTAMP,
            }
            if action == "logs":
                completion["chunks_available"] = True
            ref.update(completion, option=client.write_option(last_update_time=running_write.update_time), **options)
            audit_event("remote_command_completed", mailbox=mailbox_name,
                        action=action, request_id=request_id)
        except FailedPrecondition:
            # A newer request replaced this mailbox while the older action was running.
            continue
        except Exception as error:
            log_operation_error("execute remote mailbox command", error,
                                mailbox=mailbox_name, action=command.get("action"),
                                request_id=request_id)
            audit_event("remote_command_failed", mailbox=mailbox_name,
                        action=command.get("action"), request_id=request_id,
                        error_type=type(error).__name__)
            if running_write is not None:
                try:
                    ref.update(
                        {"state": "failed", "error": str(error) if isinstance(error, ValueError) else type(error).__name__},
                        option=client.write_option(last_update_time=running_write.update_time), **options,
                    )
                except FailedPrecondition:
                    continue

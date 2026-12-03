"""Persistent local controls, statistics, rotating logs and private command exports."""
from datetime import datetime, timezone, timedelta
from logging.handlers import TimedRotatingFileHandler
from pathlib import Path
import base64
import json
import logging
import os
import threading
import time
import zipfile
import io

RUNTIME = Path(os.environ.get("CHECKER_RUNTIME_DIR", str(Path(__file__).resolve().parent / ".local-checker")))
LOCK = threading.RLock()
FEEDS = {"notices", "placement_company", "internship_company"}

def read_json(name, default=None):
    try:
        return json.loads((RUNTIME / name).read_text())
    except (OSError, ValueError):
        return {} if default is None else default

def write_json(name, data):
    RUNTIME.mkdir(parents=True, exist_ok=True)
    with LOCK:
        target = RUNTIME / name
        pending = target.with_suffix(".pending")
        pending.write_text(json.dumps(data, separators=(",", ":")))
        pending.replace(target)

def settings():
    with LOCK:
        return read_json("settings.json", {"interval": 5, "feeds": {}})

def interval():
    return settings().get("interval", 5)

def enabled(name):
    return settings().get("feeds", {}).get(name, True)

def metric(feed, event, amount=1, **fields):
    with LOCK:
        data = read_json("statistics.json")
        row = data.setdefault(feed, {})
        row[event] = row.get(event, 0) + amount
        row.update(fields)
        write_json("statistics.json", data)

def configure_logging(name="checker"):
    RUNTIME.mkdir(parents=True, exist_ok=True)
    cutoff = time.time() - 7 * 86400
    for prefix in ("checker", "supervisor", "bootstrap"):
        for path in RUNTIME.glob(f"{prefix}.log.*"):
            if path.is_file() and path.stat().st_mtime < cutoff:
                path.unlink()
    root = logging.getLogger()
    root.setLevel(logging.INFO)
    if not any(isinstance(h, TimedRotatingFileHandler) for h in root.handlers):
        handler = TimedRotatingFileHandler(RUNTIME / f"{name}.log", when="midnight", backupCount=7, utc=True, encoding="utf-8")
        handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
        root.addHandler(handler)
    logging.getLogger("google").setLevel(logging.WARNING)
    logging.getLogger("urllib3").setLevel(logging.WARNING)


_next_cleanup = 0

def serve_commands(key_path, database, stop):
    from checker_status import mailbox
    try:
        client, _ = mailbox(key_path, database)
    except Exception as error:
        logging.warning('Remote command initialization failed: %s', type(error).__name__)
        return
    while not stop.is_set():
        try:
            process_commands(client)
        except Exception as error:
            logging.warning('Remote command queue unavailable: %s', type(error).__name__)
        stop.wait(15)


def cleanup_exports(client):
    global _next_cleanup
    if time.monotonic() < _next_cleanup:
        return
    _next_cleanup = time.monotonic() + 3600
    options = {'timeout': 10, 'retry': None}
    from google.cloud.firestore import SERVER_TIMESTAMP
    from checker_status import mailbox_ref
    ref = mailbox_ref(client, "logs")
    data = ref.get(**options).to_dict() or {}
    result = data.get("result", {})
    completed = data.get("completed_at")
    count = int(result.get("chunks", 0)) if isinstance(result, dict) else 0
    if (data.get("state") != "complete" or not data.get("chunks_available")
            or not isinstance(completed, datetime)
            or completed > datetime.now(timezone.utc) - timedelta(days=1)):
        return
    chunks = ref.collection("chunks")
    for index in range(count):
        chunks.document(f"{index:04d}").set(
            {"data": "", "expired_at": SERVER_TIMESTAMP}, merge=True, **options,
        )
    ref.update({"chunks_available": False, "export_expired_at": SERVER_TIMESTAMP}, **options)


def process_commands(client):
    # Only the managed homelab receives commands; local tray instances cannot steal them.
    if os.environ.get("CHECKER_MANAGED") != "1":
        return
    cleanup_exports(client)
    from google.cloud.firestore import SERVER_TIMESTAMP
    from google.api_core.exceptions import FailedPrecondition
    options = {"timeout": 5, "retry": None}
    from checker_status import mailbox_ref
    for mailbox_name in ("settings", "stats", "worker", "logs"):
        ref = mailbox_ref(client, mailbox_name)
        snapshot = ref.get(**options)
        command = snapshot.to_dict() or {}
        if command.get("state") != "pending":
            continue
        requested = command.get("requested_at")
        if not isinstance(requested, datetime) or not 0 <= (snapshot.read_time - requested).total_seconds() <= 120:
            try:
                ref.update(
                    {"state": "expired"},
                    option=client.write_option(last_update_time=snapshot.update_time), **options,
                )
            except FailedPrecondition:
                pass
            continue
        running_write = None
        try:
            running_write = ref.update(
                {"state": "running", "started_at": SERVER_TIMESTAMP},
                option=client.write_option(last_update_time=snapshot.update_time), **options,
            )
            action = command.get("action")
            result = {}
            if action == "settings":
                with LOCK:
                    config = {"interval": 5, "feeds": {}} if command.get("reset") else settings()
                    if "interval" in command:
                        value = command["interval"]
                        if type(value) is not int or not 1 <= value <= 3600:
                            raise ValueError("Polling interval must be 1 to 3600 seconds")
                        config["interval"] = value
                    for name, value in command.get("feeds", {}).items():
                        if name not in FEEDS or type(value) is not bool:
                            raise ValueError("Unknown feed or invalid switch")
                        config.setdefault("feeds", {})[name] = value
                    write_json("settings.json", config)
                    result = config
            elif action == "restart_worker":
                (RUNTIME / "restart-worker").touch(mode=0o600)
                result = {"message": "Worker restart queued"}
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
                ])
                cutoff = time.time() - 7 * 86400
                archive = io.BytesIO()
                with zipfile.ZipFile(archive, "w", zipfile.ZIP_DEFLATED) as z:
                    for path in files:
                        if not path.is_file() or path.stat().st_mtime < cutoff:
                            continue
                        if mode == "recent" and path.name not in {
                            "checker.log", "supervisor.log", "bootstrap.log",
                        }:
                            continue
                        data = path.read_bytes()
                        if mode == "recent":
                            data = b"\n".join(data.splitlines()[-300:])
                        z.writestr(path.name, data)
                encoded = base64.b64encode(archive.getvalue()).decode("ascii")
                chunks = [encoded[i:i+400000] for i in range(0, len(encoded), 400000)]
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
            completion = {"state": "complete", "result": result, "completed_at": SERVER_TIMESTAMP}
            if action == "logs":
                completion["chunks_available"] = True
            ref.update(completion, option=client.write_option(last_update_time=running_write.update_time), **options)
        except FailedPrecondition:
            # A newer request replaced this mailbox while the older action was running.
            continue
        except Exception as error:
            logging.warning("Remote command failed (%s)", type(error).__name__)
            if running_write is not None:
                try:
                    ref.update(
                        {"state": "failed", "error": str(error) if isinstance(error, ValueError) else type(error).__name__},
                        option=client.write_option(last_update_time=running_write.update_time), **options,
                    )
                except FailedPrecondition:
                    continue

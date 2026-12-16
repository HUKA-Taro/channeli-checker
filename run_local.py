"""Run Channel i feeds using a local snapshot."""

import argparse
import json
import logging
import os
import signal
import subprocess
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import firebase_admin
from firebase_admin import credentials

from poller import (
    configure_notification_history, feeds, notification_history_client,
    poll_feeds, wait_for_next_poll,
)
from runtime_control import RUNTIME, configure_logging, feed_interval, write_json


RUNTIME_DIR = RUNTIME
MAX_CYCLE_RETRY_SECONDS = 60


class Snapshot:
    """Store the same snapshot format as the Azure worker, on disk or in memory."""

    def __init__(self, path=None):
        self.path = path
        self.data = None

    def download_blob(self):
        try:
            data = self.path.read_bytes() if self.path else self.data
        except FileNotFoundError:
            data = None
        if data is None:
            raise FileNotFoundError()
        return SimpleNamespace(readall=lambda: data)

    def upload_blob(self, data, *, overwrite):
        content = data.encode("utf-8")
        if self.path and (not self.path.exists() or self.path.read_bytes() != content):
            pending = self.path.with_suffix(".tmp")
            pending.write_bytes(content)
            pending.replace(self.path)
        self.data = content

    def counts(self):
        state = json.loads(self.data)
        return {
            name: len(feed["records"])
            for name, feed in state["feeds"].items()
            if "records" in feed and not feed.get("retry_count")
        }


def poll_worker(snapshot, worker_stop):
    worker_started = time.time()
    seen = set()
    completed_cycles = 0
    failures = 0
    baseline_pending = set(feeds())
    while not worker_stop.is_set():
        try:
            completed_baselines = poll_feeds(snapshot, baseline_feeds=baseline_pending)
            baseline_pending.difference_update(completed_baselines or ())
            current_state = json.loads(snapshot.data or b'{"feeds":{}}')
            feed_states = current_state.get("feeds", {})
            feed_health = {
                name: {
                    "checked_at": feed_state.get("checked_at"),
                    "consecutive_failures": feed_state.get("retry_count", 0),
                }
                for name, feed_state in feed_states.items()
            }
            completed_cycles += 1
            health = {
                "pid": os.getpid(),
                "started_at": worker_started,
                "cycles": completed_cycles,
                "last_cycle_at": time.time(),
                "feeds": feed_health,
            }
            write_json("worker-health.json", health)
            write_json("worker-ready.json", health)
            logging.info(
                "Completed poll cycle %s; feeds in snapshot: %s",
                completed_cycles, len(feed_health),
            )
            for name, count in snapshot.counts().items():
                if name not in seen:
                    logging.info("%s ready, %s records in the snapshot", name, count)
                    seen.add(name)
            failures = 0
        except KeyboardInterrupt:
            logging.info("Local checker stopped.")
            break
        except Exception:
            failures += 1
            delay = min(MAX_CYCLE_RETRY_SECONDS, 2 ** min(failures, 6))
            logging.exception("Polling cycle failed; retrying in %ss", delay)
            if worker_stop.wait(delay):
                break
            continue
        if not wait_for_next_poll(
                snapshot, worker_stop, baseline_feeds=baseline_pending):
            break


def configure_runtime_history(firebase_key, status_key, database, without_status, stop):
    """Reuse the credential path selected by the active Checker runtime."""
    history_key = status_key if status_key and not without_status else firebase_key
    client = notification_history_client(history_key, database)
    return configure_notification_history(
        client, RUNTIME_DIR / "notification-history-outbox.json", stop,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--run", action="store_true", help="Start using your saved key path.")
    mode.add_argument("--check", action="store_true", help="Fetch each enabled feed once without sending alerts.")
    mode.add_argument("--firebase-key", type=Path, help="Path to your Firebase Admin key JSON.")
    parser.add_argument("--status-key", type=Path, help="Enable remote pings with a separate Firestore key.")
    parser.add_argument("--status-database", default="checker-status")
    parser.add_argument("--without-status", action="store_true",
                        help="Disable Firestore status even on the Linux homelab.")
    # Accept the legacy launcher argument so a running v1.0.5 launcher can start this worker.
    parser.add_argument("--allow-update-request", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

    configure_logging()
    worker_stop = threading.Event()
    if os.name == 'posix':
        signal.signal(signal.SIGTERM, lambda *_: worker_stop.set())
    if args.check:
        snapshot = Snapshot()
        poll_feeds(snapshot)
        counts = snapshot.counts()
        expected = feeds()
        for name in expected:
            if name in counts:
                print(f"{name}: OK, fetched {counts[name]} records")
            else:
                print(f"{name}: FAILED, see the warning above")
        return 0 if len(counts) == len(expected) else 1

    try:
        key_path_file = RUNTIME_DIR / "firebase-key-path.txt"
        key_path = args.firebase_key
        if args.run:
            if key_path_file.exists():
                key_path = Path(key_path_file.read_text(encoding="utf-8").strip())
            if key_path is None or not key_path.is_file():
                key_path = Path(input("Paste the path to your Firebase Admin JSON key: ").strip().strip('"'))
        key_path = key_path.resolve(strict=True)
        if not key_path.is_file():
            raise ValueError("Expected a Firebase Admin key file")
        firebase_admin.initialize_app(credentials.Certificate(str(key_path)))
        if args.run:
            RUNTIME_DIR.mkdir(exist_ok=True)
            key_path_file.write_text(str(key_path), encoding="utf-8")
    except (OSError, ValueError, EOFError):
        parser.exit(1, "Unable to open the Firebase Admin key. Check the path and file format.\n")

    RUNTIME_DIR.mkdir(exist_ok=True)
    snapshot = Snapshot(RUNTIME_DIR / "poll-state.json")
    with (RUNTIME_DIR / "run.lock").open("a+b") as lock:
        lock.seek(0)
        try:
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            parser.exit(1, "The local checker is already running.\n")

        logging.info("Local checker started. Feed intervals: %s",
                     {name: feed_interval(name) for name in feeds()})
        logging.info("Snapshot: %s", snapshot.path)
        status_stop = threading.Event()
        status_key = args.status_key
        if status_key is None and args.firebase_key:
            status_key = key_path
        try:
            configure_runtime_history(
                key_path, status_key, args.status_database,
                args.without_status, status_stop,
            )
        except Exception as error:
            from runtime_control import log_operation_error
            log_operation_error("configure Checker notification history", error)
        if status_key and not args.without_status:
            from checker_status import publish_app_versions, respond

            if not status_key.is_file():
                parser.exit(1, "The Firestore status key file does not exist.\n")
            if os.environ.get("CHECKER_MANAGED") == "1":
                from runtime_control import serve_commands
                threading.Thread(target=serve_commands, args=(status_key, args.status_database, status_stop), daemon=True, name="remote-commands").start()
            homelab = None
            if os.name == "posix" and args.firebase_key:
                try:
                    commit = subprocess.check_output(
                        ["git", "rev-parse", "--short=12", "HEAD"], cwd=RUNTIME_DIR.parent,
                        text=True, timeout=5, stderr=subprocess.DEVNULL,
                    ).strip()
                    version = subprocess.run(
                        ["git", "describe", "--tags", "--exact-match", "--match", "v[0-9]*"],
                        cwd=RUNTIME_DIR.parent, capture_output=True, text=True, timeout=5,
                    ).stdout.strip()
                except (OSError, subprocess.SubprocessError):
                    version, commit = "", ""
                homelab = (version, commit)
            threading.Thread(
                target=respond, args=(status_key, args.status_database, snapshot, status_stop, homelab),
                daemon=True, name="checker-status",
            ).start()
            threading.Thread(
                target=publish_app_versions,
                args=(status_key, args.status_database, status_stop),
                daemon=True, name="app-versions",
            ).start()
        write_json("worker-starting.json", {"pid": os.getpid(), "started_at": time.time()})
        try:
            poll_worker(snapshot, worker_stop)
        except KeyboardInterrupt:
            logging.info("Local checker stopped.")
        finally:
            status_stop.set()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

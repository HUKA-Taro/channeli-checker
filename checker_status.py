"""Private Firestore mailbox for on-demand checker health checks."""

import argparse
from datetime import datetime, timedelta, timezone
import json
import logging
import os
from pathlib import Path
import time
from uuid import uuid4

from firebase_admin import credentials
from google.api_core.exceptions import AlreadyExists, FailedPrecondition
from google.cloud.firestore import Client, SERVER_TIMESTAMP


POLL_SECONDS = 15
CONTROL_DOC = "checker_status/homelab_control"
MAILBOXES_SUBCOLLECTION = "mailboxes"
MAILBOX_DOCUMENTS = {"status", "update", "settings", "stats", "worker", "logs"}
HOST_TTL = timedelta(seconds=90)
FEED_NAMES = ("notices", "placement_company", "internship_company")
TIMEOUT_SECONDS = 40
RPC_OPTIONS = {"retry": None, "timeout": 5}
INITIAL_MAILBOX_RETRY_SECONDS = 15
MAX_MAILBOX_RETRY_SECONDS = 300


def mailbox_ref(client, name):
    if name not in MAILBOX_DOCUMENTS:
        raise ValueError(f"Unknown checker mailbox: {name}")
    return client.document(CONTROL_DOC).collection(MAILBOXES_SUBCOLLECTION).document(name)


def mailbox(key_path, database):
    credential = credentials.Certificate(str(key_path))
    client = Client(
        project=credential.project_id, credentials=credential.get_credential(),
        database=database,
    )
    return client, mailbox_ref(client, "status")


def mailbox_until_available(key_path, database, stop, service):
    delay = INITIAL_MAILBOX_RETRY_SECONDS
    while not stop.is_set():
        try:
            return mailbox(key_path, database)
        except Exception as error:
            logging.warning("Could not initialize %s: %s; retrying in %ss",
                            service, type(error).__name__, delay)
            if stop.wait(delay):
                break
            delay = min(MAX_MAILBOX_RETRY_SECONDS, delay * 2)
    return None, None


def publish_heartbeat(client, host_id, feed_state):
    from runtime_control import max_feed_interval, settings

    config = settings()
    freshness = timedelta(seconds=max(HOST_TTL.total_seconds(), max_feed_interval(config) + 120))
    feed_state = feed_state if isinstance(feed_state, dict) else {}
    roster = client.document("checker_status/hosts")
    public = client.document("checker_status/public")
    for _ in range(3):
        previous = roster.get(**RPC_OPTIONS)
        entries = (previous.to_dict() or {}).get("hosts", {})
        entries = entries if isinstance(entries, dict) else {}
        # Compare against Firestore's read time to avoid host clock drift.
        current = previous.read_time
        hosts = {}
        for key, entry in entries.items():
            if not isinstance(entry, dict):
                continue
            expiry = entry.get("expires_at")
            feeds = entry.get("feeds")
            if (not isinstance(expiry, datetime) or expiry.tzinfo is None
                    or expiry <= current or not isinstance(feeds, dict)):
                continue
            hosts[key] = {"expires_at": expiry, "feeds": {
                name: feeds.get(name) is True for name in FEED_NAMES
            }}
        local_now = datetime.now(timezone.utc)
        health = {}
        for name in FEED_NAMES:
            feed = feed_state.get(name, {})
            feed = feed if isinstance(feed, dict) else {}
            checked = feed.get("checked_at")
            try:
                checked = datetime.fromisoformat(checked) if isinstance(checked, str) else checked
                if not isinstance(checked, datetime):
                    raise ValueError("Missing feed timestamp")
                if checked.tzinfo is None:
                    checked = checked.replace(tzinfo=timezone.utc)
                feed_seconds = config.get("feed_intervals", {}).get(name, config["interval"])
                health[name] = bool(
                    config["feeds"].get(name, True) and not feed.get("retry_count")
                    and timedelta(0) <= local_now - checked < timedelta(
                        seconds=max(HOST_TTL.total_seconds(), feed_seconds + 120)
                    )
                )
            except (TypeError, ValueError, OverflowError):
                health[name] = False
        hosts[host_id] = {"expires_at": current + HOST_TTL, "feeds": health}
        combined = {
            name: any(entry["feeds"].get(name) for entry in hosts.values())
            for name in FEED_NAMES
        }
        batch = client.batch()
        if previous.exists:
            batch.update(
                roster, {"hosts": hosts},
                option=client.write_option(last_update_time=previous.update_time),
            )
        else:
            batch.create(roster, {"hosts": hosts})
        batch.set(public, {"updated_at": SERVER_TIMESTAMP, **combined})
        try:
            batch.commit(**RPC_OPTIONS)
            return True
        except (AlreadyExists, FailedPrecondition):
            # Another checker published first. Merge again from its revision.
            continue
    logging.warning("Heartbeat contention; will retry on the next cycle")
    return False


def publish_app_versions(key_path, database, stop):
    from app_versions import INTERVAL_SECONDS, publish_versions

    client, _ = mailbox_until_available(key_path, database, stop, "version publisher")
    if client is None:
        return
    while not stop.is_set():
        try:
            defer = publish_versions(client) or 0
        except Exception as error:
            logging.exception("Version publisher cycle failed; retrying after the normal interval (%s)",
                              type(error).__name__)
            defer = 0
        stop.wait(max(INTERVAL_SECONDS, defer))


def respond(key_path, database, snapshot, stop, homelab=None):
    client, ref = mailbox_until_available(key_path, database, stop, "status mailbox")
    if client is None:
        return
    host_id = uuid4().hex
    overview = None
    next_heartbeat = 0
    while not stop.is_set():
        if time.monotonic() >= next_heartbeat:
            next_heartbeat = time.monotonic() + 30
            try:
                state = json.loads(snapshot.data or b'{"feeds": {}}')
                if publish_heartbeat(client, host_id, state["feeds"]):
                    from runtime_control import write_json
                    write_json("firestore-heartbeat.json", {"pid": os.getpid(), "at": time.time()})
            except Exception as error:
                logging.warning("Public heartbeat unavailable: %s", type(error).__name__)
        try:
            request = ref.get(**RPC_OPTIONS)
            ping = request.to_dict() or {}
            requested = ping.get("requested_at")
            if (ping.get("request_id") and not ping.get("responded_at")
                    and isinstance(requested, datetime)
                    and datetime.now(timezone.utc) - requested < timedelta(minutes=1)):
                state = json.loads(snapshot.data or b'{"feeds": {}}')
                from runtime_control import enabled
                feeds = {
                    name: {
                        "enabled": enabled(name),
                        "last_success": state["feeds"].get(name, {}).get("checked_at"),
                        "last_push_accepted": state["feeds"].get(name, {}).get("last_push_accepted"),
                        "consecutive_failures": state["feeds"].get(name, {}).get("retry_count", 0),
                    }
                    for name in FEED_NAMES
                }
                from runtime_control import firestore_timestamp_fields
                response = firestore_timestamp_fields({
                    "state": "complete", "responded_at": SERVER_TIMESTAMP, "feeds": feeds,
                })
                if homelab is not None:
                    from runtime_control import read_json
                    runtime = read_json("runtime.json")
                    response.update({
                        "version": runtime.get("runtime_version", homelab[0]),
                        "commit": runtime.get("runtime_commit", homelab[1]),
                        "bootstrap_version": runtime.get("bootstrap_version", "unknown"),
                        "bootstrap_commit": runtime.get("bootstrap_commit", "unknown"),
                        "update_status": firestore_timestamp_fields(read_json("update-status.json")),
                        "managed": os.environ.get("CHECKER_MANAGED") == "1",
                    })
                ref.update(
                    response,
                    option=client.write_option(last_update_time=request.update_time),
                    **RPC_OPTIONS,
                )
        except FailedPrecondition:
            # A newer ping replaced the one that was read.
            pass
        except Exception as error:
            logging.warning("Status mailbox unavailable: %s", type(error).__name__)
        if homelab is not None:
            respond_to_update(client, *homelab)
            publish_update_progress(client)
            overview = publish_control_overview(client, overview)
        stop.wait(POLL_SECONDS)


def publish_control_overview(client, previous=None):
    """Refresh the console overview only when startup or update metadata changes."""
    from runtime_control import firestore_timestamp_fields, read_json

    try:
        runtime = read_json("runtime.json")
        worker = read_json("worker-starting.json")
        update = read_json("update-status.json")
        if not runtime.get("runtime_version") or worker.get("pid") != os.getpid():
            return previous
        started = firestore_timestamp_fields({"started_at": worker.get("started_at")})["started_at"]
        checked = firestore_timestamp_fields({"at": update.get("at")})["at"]
        if not isinstance(started, datetime):
            return previous
        if not isinstance(checked, datetime):
            checked = None
        fields = {
            "runtime_version": runtime["runtime_version"],
            "bootstrap_version": runtime.get("bootstrap_version", "unknown"),
            "last_started_at": started,
            "last_update": {
                "state": update.get("state"), "version": update.get("version"),
                "checked_at": checked, "error_code": update.get("error_code"),
                "reason": update.get("reason"),
            },
        }
        if fields != previous:
            client.document(CONTROL_DOC).set(
                {**fields, "overview_updated_at": SERVER_TIMESTAMP},
                merge=list(fields) + ["overview_updated_at"], **RPC_OPTIONS,
            )
        return fields
    except Exception as error:
        logging.warning("Control overview unavailable: %s", type(error).__name__)
        return previous


def publish_update_progress(client):
    """Mirror durable update outcomes after the request acknowledgement."""
    from runtime_control import firestore_timestamp_fields, read_json

    progress = firestore_timestamp_fields(read_json("update-status.json"))
    if not progress.get("state"):
        return
    ref = mailbox_ref(client, "update")
    try:
        snapshot = ref.get(**RPC_OPTIONS)
        current = snapshot.to_dict() or {}
        # Leave new requests untouched until their acknowledgement is committed.
        if not snapshot.exists or current.get("state") in {"pending", "running"}:
            return
        request_id = progress.get("request_id")
        if request_id and request_id != current.get("request_id"):
            return
        requested, checked = current.get("requested_at"), progress.get("at")
        if (isinstance(requested, datetime) and isinstance(checked, datetime)
                and checked < requested):
            return
        fields = {
            "update_status": progress,
            "update_state": progress["state"],
            "error_code": progress.get("error_code"),
        }
        if all(current.get(key) == value for key, value in fields.items()):
            return
        fields["progress_updated_at"] = SERVER_TIMESTAMP
        ref.update(fields, option=client.write_option(last_update_time=snapshot.update_time),
                   **RPC_OPTIONS)
    except FailedPrecondition:
        # A newer admin request won the race; the next pass will re-read it.
        pass
    except Exception as error:
        logging.warning("Update progress mailbox unavailable: %s", type(error).__name__)


def respond_to_update(client, version, commit):
    ref = mailbox_ref(client, "update")
    try:
        request = ref.get(**RPC_OPTIONS)
        ping = request.to_dict() or {}
        requested = ping.get("requested_at")
        if (not ping.get("request_id") or ping.get("responded_at")
                or ping.get("action") != "update"
                or not isinstance(requested, datetime)
                or not timedelta(0) <= request.read_time - requested < timedelta(minutes=1)):
            return
        from runtime_control import RUNTIME, audit_event, read_json, write_json
        runtime = read_json("runtime.json")
        from runtime_control import firestore_timestamp_fields
        fields = firestore_timestamp_fields({
            "state": "complete",
            "responded_at": SERVER_TIMESTAMP,
            "version": runtime.get("runtime_version", version),
            "commit": runtime.get("runtime_commit", commit),
            "bootstrap_version": runtime.get("bootstrap_version", "unknown"),
            "bootstrap_commit": runtime.get("bootstrap_commit", "unknown"),
            "update_status": read_json("update-status.json"),
            "managed": os.environ.get("CHECKER_MANAGED") == "1",
        })
        if ping.get("action") == "update" and fields["managed"]:
            marker = RUNTIME / "update-request"
            marker.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            write_json("update-request", {"request_id": ping.get("request_id")})
            audit_event("remote_update_request_queued", request_id=ping.get("request_id"),
                        version=runtime.get("runtime_version", version))
            fields["result"] = "update check queued"
        elif ping.get("action") == "update":
            fields["result"] = "Update unavailable: restart the service with the new run_homelab.py bootstrap"
            audit_event("remote_update_request_unavailable", request_id=ping.get("request_id"))
        ref.update(
            fields,
            option=client.write_option(last_update_time=request.update_time),
            **RPC_OPTIONS,
        )
    except FailedPrecondition:
        pass
    except Exception as error:
        logging.warning("Homelab version query unavailable: %s", type(error).__name__)


def format_ist(value):
    if not value:
        return 'none yet'
    try:
        moment = value if isinstance(value, datetime) else datetime.fromisoformat(value)
        if moment.tzinfo is None:
            moment = moment.replace(tzinfo=timezone.utc)
        age = max(0, int((datetime.now(timezone.utc) - moment).total_seconds()))
        if age < 60:
            relative_age = f"{age} {'second' if age == 1 else 'seconds'} ago"
        else:
            hours, remainder = divmod(age, 3600)
            minutes, seconds = divmod(remainder, 60)
            parts = []
            if hours:
                parts.append(f"{hours} {'hour' if hours == 1 else 'hours'}")
            parts.append(f"{minutes} {'minute' if minutes == 1 else 'minutes'}")
            parts.append(f"{seconds} {'second' if seconds == 1 else 'seconds'}")
            relative_age = " ".join(parts) + " ago"
        return moment.astimezone(timezone(timedelta(hours=5, minutes=30))).strftime('%d %b %Y, %I:%M:%S %p IST') + f' ({relative_age})'
    except (ValueError, TypeError):
        return str(value)


def parse_feed_intervals(entries):
    parsed = {}
    for entry in entries or ():
        name, separator, raw_value = entry.partition("=")
        if not separator or name not in FEED_NAMES:
            raise ValueError("Use --feed-interval notices=N, placement_company=N, or internship_company=N")
        if raw_value.casefold() == "default":
            parsed[name] = None
            continue
        try:
            value = int(raw_value)
        except ValueError as error:
            raise ValueError("Feed interval must be 'default' or a whole number from 1 to 1800") from error
        if not 1 <= value <= 1800:
            raise ValueError("Feed interval must be from 1 to 1800 seconds")
        parsed[name] = value
    return parsed


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--key", required=True, type=Path)
    parser.add_argument("--database", default="checker-status")
    action = parser.add_mutually_exclusive_group()
    action.add_argument("--version", action="store_true", help="Ask which checker release the homelab is running.")
    action.add_argument("--update", action="store_true", help="Ask the homelab to check GitHub for an update now.")
    action.add_argument("--restart-worker", action="store_true", help="Restart the worker without restarting the service.")
    action.add_argument("--defaults", action="store_true", help="Restore five-second polling with all feeds enabled.")
    action.add_argument("--interval", type=int,
                        help="Set the default polling interval for feeds without an override (1–1800 seconds).")
    action.add_argument("--stats", action="store_true", help="Retrieve statistics, settings and update progress.")
    action.add_argument("--logs", choices=("recent", "all"), help="Download recent or seven-day logs.")
    parser.add_argument("--feed", action="append", help="Persist a feed switch, e.g. notices=off.")
    parser.add_argument("--feed-interval", action="append",help="Override one feed interval, e.g. notices=300 or placement_company=default.",)
    parser.add_argument("--output", help="Destination ZIP for downloaded logs.")
    args = parser.parse_args()
    if args.interval is not None and not 1 <= args.interval <= 1800:
        parser.error("Interval must be 1–1800 seconds")
    try:
        parsed_feed_intervals = parse_feed_intervals(args.feed_interval)
    except ValueError as error:
        parser.error(str(error))
    if (args.feed or args.feed_interval) and (
            args.version or args.update or args.stats or args.logs or args.restart_worker):
        parser.error("Feed settings can only be combined with polling interval settings")
    if args.defaults and (args.interval is not None or args.feed or args.feed_interval):
        parser.error("--defaults cannot be combined with other settings")

    try:
        client, ref = mailbox(args.key, args.database)
        args.parsed_feed_intervals = parsed_feed_intervals
        if args.interval is not None or args.stats or args.logs or args.feed or args.feed_interval or args.restart_worker or args.defaults:
            from remote_commands import execute
            return execute(client, args)
        ref = mailbox_ref(client, "update" if args.update else "status")
        existing = ref.get(**RPC_OPTIONS)
        current = existing.to_dict() or {}
        requested = current.get("requested_at")
        busy = current.get("state") in {"pending", "running"}
        if busy and isinstance(requested, datetime):
            busy = datetime.now(timezone.utc) - requested < timedelta(seconds=90)
        if busy:
            mailbox_name = "update" if args.update else "status"
            parser.exit(1, f"The {mailbox_name} mailbox is busy with request {current.get('request_id', 'unknown')}. Retry after it finishes.\n")
        request_id = uuid4().hex
        start = time.monotonic()
        requested_action = "update" if args.update else "version" if args.version else "status"
        ref.set({"request_id": request_id, "requested_at": SERVER_TIMESTAMP,
                 "action": requested_action, "state": "pending"},
                **RPC_OPTIONS)
        while time.monotonic() - start < TIMEOUT_SECONDS:
            reply = ref.get(**RPC_OPTIONS).to_dict() or {}
            if reply.get("request_id") != request_id:
                parser.exit(1, "A newer request replaced this mailbox request. Retry when it finishes.\n")
            if reply.get("responded_at"):
                elapsed = time.monotonic() - start
                print(f"Checker replied in {elapsed:.1f}s (includes waiting for its mailbox check).")
                if args.version:
                    print(f"Runtime release: {reply.get('version') or 'untagged'} "
                          f"({reply.get('commit') or 'unknown commit'}).")
                    print(f"Bootstrap release: {reply.get('bootstrap_version') or 'unknown'} "
                          f"({reply.get('bootstrap_commit') or 'unknown commit'}).")
                if args.version and reply.get("update_status"):
                    progress = reply['update_status']
                    print('Update: ' + str(progress.get('state', 'unknown')))
                    if progress.get('version'): print('  Release: ' + str(progress['version']))
                    if progress.get('reason'): print('  Details: ' + str(progress['reason']))
                    if isinstance(progress.get('at'), (int, float, datetime)):
                        checked_at = progress['at']
                        if isinstance(checked_at, (int, float)):
                            checked_at = datetime.fromtimestamp(checked_at, timezone.utc)
                        print('  Checked: ' + format_ist(checked_at))
                if args.update:
                    print(f"Homelab runtime {reply.get('version') or 'untagged'}: "
                          f"{reply.get('result') or 'update check queued'}.")
                for name, info in reply.get("feeds", {}).items():
                    print(f"{name}: {'checking' if info.get('enabled', True) else 'manually paused'}")
                    print(f"  Last successful poll: {format_ist(info['last_success'])}")
                    print(f"  Consecutive failures: {info['consecutive_failures']}")
                    print(f"  Last accepted push:   {format_ist(info.get('last_push_accepted'))}")
                return 0
            time.sleep(1)
        parser.exit(1, f"No reply within {TIMEOUT_SECONDS}s. Check the homelab process and Firestore access.\n")
    except Exception as error:
        parser.exit(1, f"Firestore ping failed: {type(error).__name__}. Check the key, database and IAM.\n")


if __name__ == "__main__":
    raise SystemExit(main())

"""Private Firestore mailbox for on-demand checker health checks."""

import argparse
import errno
from datetime import datetime, timedelta, timezone
import json
import logging
import math
import os
from pathlib import Path
import socket
import time
from uuid import uuid4

from firebase_admin import credentials
from google.api_core.exceptions import AlreadyExists, FailedPrecondition
from google.cloud.firestore import Client, DELETE_FIELD, SERVER_TIMESTAMP
from runtime_control import log_operation_error


CONTROL_DOC = "checker_status/homelab_control"
MAILBOXES_SUBCOLLECTION = "mailboxes"
MAILBOX_DOCUMENTS = {
    "status", "update", "settings", "stats", "worker", "logs", "power",
}
HOST_TTL = timedelta(seconds=90)
FEED_NAMES = ("notices", "placement_company", "internship_company")
INTERVAL_FEEDS = {
    "notices": "notices",
    "placement": "placement_company",
    "placement_company": "placement_company",
    "internship": "internship_company",
    "internship_company": "internship_company",
}
FEED_LABELS = {
    "notices": "Noticeboard",
    "placement_company": "Placement",
    "internship_company": "Internship",
}
TIMEOUT_SECONDS = 40
RPC_OPTIONS = {"retry": None, "timeout": 5}
INITIAL_MAILBOX_RETRY_SECONDS = 15
MAX_MAILBOX_RETRY_SECONDS = 300
MAX_TIMED_CONTROL_SECONDS = 30 * 86400
HEARTBEAT_RETRY_BASE_SECONDS = 5
HEARTBEAT_RETRY_MAX_SECONDS = 60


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


def mailbox_reply_ready(reply, request_id):
    """A stale response timestamp cannot complete a newer pending request."""
    return (
        isinstance(reply, dict)
        and reply.get("request_id") == request_id
        and reply.get("state") == "complete"
        and bool(reply.get("responded_at"))
    )


def status_mailbox_request(request_id, action):
    """Build a fresh request without exposing the previous reply as current."""
    return {
        "request_id": request_id,
        "requested_at": SERVER_TIMESTAMP,
        "action": action,
        "state": "pending",
        "started_at": None,
        "completed_at": None,
        "responded_at": None,
        "version": None,
        "commit": None,
        "bootstrap_version": None,
        "bootstrap_commit": None,
        "update_status": None,
        "update_state": None,
        "progress_updated_at": None,
        "result": None,
        "error": None,
        "error_code": None,
        "managed": None,
        "feeds": None,
    }


def fresh_mailbox_request_fields(request, previous):
    """Remove every prior document field omitted from the next mailbox request."""
    fields = {name: DELETE_FIELD for name in previous if name not in request}
    fields.update(request)
    return fields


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


def remote_mailbox_policy(client):
    """Return whether normal mailboxes are active and their polling cadence."""
    from runtime_control import normalize_service_config
    try:
        snapshot = mailbox_ref(client, "power").get(**RPC_OPTIONS)
        data = snapshot.to_dict() or {}
    except Exception:
        from runtime_control import SERVICE_CADENCE_BOUNDS
        return False, SERVICE_CADENCE_BOUNDS["mailboxes"][0], (
            "Could not verify Home Lab power state; retry when Firestore is reachable."
        )
    server_now = getattr(snapshot, "read_time", None)
    if isinstance(server_now, datetime):
        if server_now.tzinfo is None:
            server_now = server_now.replace(tzinfo=timezone.utc)
        now_seconds = server_now.timestamp()
    else:
        now_seconds = time.time()
    config = normalize_service_config(data, now=now_seconds)
    desired = data.get("desired_state", "active")
    applied = data.get("applied_state", desired)
    pending_control = bool(data.get("request_id")
                           and data.get("applied_request_id") != data.get("request_id"))
    resume_at = data.get("resume_at")
    resume_seconds = _timestamp_seconds(resume_at)
    resume_expired = resume_seconds is not None and resume_seconds <= now_seconds
    paused = desired == "paused" and not resume_expired or applied == "paused"
    enabled = config["modules"]["mailboxes"] and not paused and not pending_control
    return enabled, config["cadences"]["mailboxes"], (
        "The Home Lab is paused; use `--power on` first." if paused
        else "A power, module, or cadence change is being applied; check `--power status` and retry." if pending_control
        else "Admin mailboxes are disabled; use `--module mailboxes on` first." if not enabled
        else None
    )


def mailbox_until_available(key_path, database, stop, service):
    delay = INITIAL_MAILBOX_RETRY_SECONDS
    while not stop.is_set():
        try:
            return mailbox(key_path, database)
        except Exception as error:
            log_operation_error(f"initialize {service}", error, retry_in_seconds=delay)
            if stop.wait(delay):
                break
            delay = min(MAX_MAILBOX_RETRY_SECONDS, delay * 2)
    return None, None


def publish_heartbeat(client, host_id, feed_state, *, force_offline=False, retire=False):
    from runtime_control import service_config, settings

    config = settings()
    services = service_config()
    heartbeat_enabled = services["modules"]["heartbeat"] and not force_offline
    heartbeat_seconds = services["cadences"]["heartbeat"]
    host_ttl = timedelta(seconds=max(
        HOST_TTL.total_seconds(), heartbeat_seconds * 3 if heartbeat_enabled else HOST_TTL.total_seconds(),
    ))
    feed_state = feed_state if isinstance(feed_state, dict) else {}
    roster = client.document("checker_status/hosts")
    public = client.document("checker_status/public")
    for _ in range(3):
        try:
            previous = roster.get(**RPC_OPTIONS)
        except Exception as error:
            log_operation_error("read Firestore heartbeat host roster", error,
                                host_id=host_id)
            raise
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
                if not heartbeat_enabled:
                    health[name] = False
                    continue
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
        if retire:
            hosts.pop(host_id, None)
        else:
            hosts[host_id] = {"expires_at": current + host_ttl, "feeds": health}
        combined = {
            name: any(entry["feeds"].get(name) for entry in hosts.values())
            for name in FEED_NAMES
        }
        public_expiry = max(
            (entry["expires_at"] for entry in hosts.values()), default=current,
        )
        batch = client.batch()
        if previous.exists:
            batch.update(
                roster, {"hosts": hosts},
                option=client.write_option(last_update_time=previous.update_time),
            )
        else:
            batch.create(roster, {"hosts": hosts})
        batch.set(public, {
            "updated_at": SERVER_TIMESTAMP,
            "expires_at": public_expiry,
            **combined,
        })
        try:
            batch.commit(**RPC_OPTIONS)
            return True
        except (AlreadyExists, FailedPrecondition):
            # Another checker published first. Merge again from its revision.
            continue
        except Exception as error:
            log_operation_error("commit Firestore heartbeat batch", error,
                                host_id=host_id)
            raise
    return False


def heartbeat_error_is_transient(error):
    """Retry network and temporary Google API failures, not auth/config errors."""
    transient_names = {
        "Aborted", "DeadlineExceeded", "InternalServerError", "ServiceUnavailable",
        "TooManyRequests", "TransportError", "Unavailable", "ResourceExhausted",
    }
    transient_codes = {
        "ABORTED", "DEADLINE_EXCEEDED", "INTERNAL", "RESOURCE_EXHAUSTED",
        "UNAVAILABLE", "UNKNOWN",
    }
    pending, seen = [error], set()
    while pending:
        current = pending.pop()
        if current is None or id(current) in seen:
            continue
        seen.add(id(current))
        if isinstance(current, (TimeoutError, ConnectionError, socket.timeout, socket.gaierror)):
            return True
        if isinstance(current, OSError) and current.errno in {
            errno.ETIMEDOUT, errno.ECONNRESET, errno.ECONNREFUSED,
            errno.ENETUNREACH, errno.EHOSTUNREACH, errno.EPIPE,
        }:
            return True
        if type(current).__name__ in transient_names:
            return True
        code = getattr(current, "code", None)
        if callable(code):
            try:
                code = code()
            except Exception:
                code = None
        if code is not None and any(value in str(code).upper() for value in transient_codes):
            return True
        pending.extend((getattr(current, "__cause__", None),
                        getattr(current, "__context__", None)))
    return False


def heartbeat_retry_delay(failure_count):
    """Return capped 5, 10, 20, 40, 60 second recovery delays."""
    exponent = max(0, min(int(failure_count) - 1, 30))
    return min(HEARTBEAT_RETRY_MAX_SECONDS,
               HEARTBEAT_RETRY_BASE_SECONDS * (2 ** exponent))


class HeartbeatRetryPolicy:
    """Track bounded retry delays independently for publishing and retirement."""

    def __init__(self):
        self.failures = 0

    def failed(self, *, transient, normal_interval):
        if not transient:
            self.failures = 0
            return normal_interval
        self.failures += 1
        return heartbeat_retry_delay(self.failures)

    def succeeded(self):
        self.failures = 0


def publish_app_versions(key_path, database, stop):
    from app_versions import publish_versions
    from runtime_control import read_json, service_config, write_json

    client, _ = mailbox_until_available(key_path, database, stop, "version publisher")
    if client is None:
        return
    schedule = read_json("app-version-schedule.json")
    last_attempt = schedule.get("last_attempt_at")
    last_attempt = float(last_attempt) if type(last_attempt) in (int, float) else None
    rate_limit_until = schedule.get("rate_limit_until")
    rate_limit_until = float(rate_limit_until) if type(rate_limit_until) in (int, float) else 0
    config = service_config()
    interval = config["cadences"]["app_versions"]
    next_wall = max(last_attempt + interval if last_attempt is not None else 0, rate_limit_until)
    next_check = time.monotonic() + max(0, next_wall - time.time())
    was_enabled = config["modules"]["app_versions"]
    while not stop.is_set():
        config = service_config()
        new_interval = config["cadences"]["app_versions"]
        if new_interval != interval:
            interval = new_interval
            next_wall = max(last_attempt + interval if last_attempt is not None else 0, rate_limit_until)
            next_check = time.monotonic() + max(0, next_wall - time.time())
        if not config["modules"]["app_versions"]:
            was_enabled = False
            stop.wait(15)
            continue
        if not was_enabled:
            was_enabled = True
            if next_wall <= time.time():
                next_check = time.monotonic()
        now = time.monotonic()
        if now >= next_check:
            last_attempt = time.time()
            write_json("app-version-schedule.json", {
                "last_attempt_at": last_attempt, "rate_limit_until": rate_limit_until,
            })
            try:
                defer = publish_versions(client) or 0
            except Exception as error:
                log_operation_error("app version publisher cycle", error,
                                    retry_in_seconds=interval)
                defer = 0
            rate_limit_until = time.time() + defer if defer else 0
            write_json("app-version-schedule.json", {
                "last_attempt_at": last_attempt, "rate_limit_until": rate_limit_until,
            })
            next_wall = max(last_attempt + interval, rate_limit_until)
            next_check = time.monotonic() + max(0, next_wall - time.time())
        stop.wait(max(1, min(15, next_check - time.monotonic())))


def respond(key_path, database, snapshot, stop, homelab=None):
    from runtime_control import persistent_host_id, service_config

    client, ref = mailbox_until_available(key_path, database, stop, "status mailbox")
    if client is None:
        return
    host_id = persistent_host_id() if homelab is not None else uuid4().hex
    overview = None
    next_heartbeat = 0
    next_mailbox = 0
    last_heartbeat = None
    last_mailbox = None
    last_heartbeat_interval = None
    last_mailbox_interval = None
    previous_heartbeat_enabled = None
    previous_mailboxes_enabled = None
    offline_published = False
    heartbeat_retry = HeartbeatRetryPolicy()
    retirement_retry = HeartbeatRetryPolicy()
    next_retirement = 0
    while not stop.is_set():
        services = service_config()
        now = time.monotonic()
        heartbeat_on = services["modules"]["heartbeat"]
        heartbeat_interval = services["cadences"]["heartbeat"]
        mailboxes_on = services["modules"]["mailboxes"]
        mailbox_interval = services["cadences"]["mailboxes"]
        if heartbeat_interval != last_heartbeat_interval:
            # Publish promptly so the public expiry reflects a changed cadence
            # before the previous host lease runs out.
            next_heartbeat = now
            last_heartbeat_interval = heartbeat_interval
        if mailbox_interval != last_mailbox_interval:
            next_mailbox = (now if last_mailbox is None
                            else last_mailbox + mailbox_interval)
            last_mailbox_interval = mailbox_interval
        if heartbeat_on:
            if previous_heartbeat_enabled is False:
                next_heartbeat = now
            offline_published = False
            retirement_retry.succeeded()
            next_retirement = 0
            if now >= next_heartbeat:
                next_heartbeat = now + heartbeat_interval
                last_heartbeat = now
                attempt_started = time.monotonic()
                try:
                    state = json.loads(snapshot.data or b'{"feeds": {}}')
                    if publish_heartbeat(client, host_id, state["feeds"]):
                        from runtime_control import write_json
                        write_json("firestore-heartbeat.json", {"pid": os.getpid(), "at": time.time()})
                        heartbeat_retry.succeeded()
                    else:
                        delay = heartbeat_retry.failed(
                            transient=True, normal_interval=heartbeat_interval,
                        )
                        next_heartbeat = time.monotonic() + delay
                        log_operation_error(
                            "publish Firestore heartbeat", RuntimeError("heartbeat write contention"),
                            attempt=heartbeat_retry.failures, retry_in_seconds=delay,
                            elapsed_seconds=round(time.monotonic() - attempt_started, 3),
                        )
                except Exception as error:
                    transient = heartbeat_error_is_transient(error)
                    delay = heartbeat_retry.failed(
                        transient=transient, normal_interval=heartbeat_interval,
                    )
                    next_heartbeat = time.monotonic() + delay
                    log_operation_error(
                        "publish Firestore heartbeat", error,
                        attempt=heartbeat_retry.failures or 1,
                        retryable=transient,
                        retry_in_seconds=delay,
                        elapsed_seconds=round(time.monotonic() - attempt_started, 3),
                    )
        elif not offline_published and now >= next_retirement:
            try:
                offline_published = publish_heartbeat(
                    client, host_id, {}, force_offline=True, retire=True,
                )
                if offline_published:
                    retirement_retry.succeeded()
                    next_retirement = 0
                else:
                    delay = retirement_retry.failed(
                        transient=True, normal_interval=heartbeat_interval,
                    )
                    next_retirement = time.monotonic() + delay
                    log_operation_error(
                        "retire Firestore heartbeat", RuntimeError("heartbeat retirement contention"),
                        attempt=retirement_retry.failures, retry_in_seconds=delay,
                    )
            except Exception as error:
                transient = heartbeat_error_is_transient(error)
                delay = retirement_retry.failed(
                    transient=transient,
                    normal_interval=HEARTBEAT_RETRY_MAX_SECONDS,
                )
                next_retirement = time.monotonic() + delay
                log_operation_error(
                    "retire Firestore heartbeat", error,
                    attempt=retirement_retry.failures or 1,
                    retryable=transient,
                    retry_in_seconds=delay,
                )
        previous_heartbeat_enabled = heartbeat_on

        if mailboxes_on and previous_mailboxes_enabled is False:
            next_mailbox = now
        if mailboxes_on and now >= next_mailbox:
            next_mailbox = now + mailbox_interval
            last_mailbox = now
            try:
                request = ref.get(**RPC_OPTIONS)
                ping = request.to_dict() or {}
                requested = ping.get("requested_at")
                if (ping.get("request_id") and not ping.get("responded_at")
                        and isinstance(requested, datetime)
                        and timedelta(0) <= datetime.now(timezone.utc) - requested
                        < timedelta(seconds=services["cadences"]["mailboxes"] + 60)):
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
                log_operation_error("read or update status mailbox", error)
            if homelab is not None:
                try:
                    respond_to_update(client, *homelab)
                    publish_update_progress(client)
                    overview = publish_control_overview(client, overview)
                except Exception as error:
                    log_operation_error("refresh update mailboxes and control overview", error)
        previous_mailboxes_enabled = mailboxes_on
        waits = [15]
        if heartbeat_on:
            waits.append(max(1, next_heartbeat - time.monotonic()))
        if mailboxes_on:
            waits.append(max(1, next_mailbox - time.monotonic()))
        if not heartbeat_on and not offline_published:
            waits.append(max(1, next_retirement - time.monotonic()))
        stop.wait(min(waits))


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
        log_operation_error("publish Home Lab control overview", error)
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
        log_operation_error("publish update progress mailbox", error)


def respond_to_update(client, version, commit):
    ref = mailbox_ref(client, "update")
    try:
        request = ref.get(**RPC_OPTIONS)
        ping = request.to_dict() or {}
        requested = ping.get("requested_at")
        from runtime_control import service_cadence
        request_age = timedelta(seconds=service_cadence("mailboxes") + 60)
        if (not ping.get("request_id") or ping.get("responded_at")
                or ping.get("action") != "update"
                or not isinstance(requested, datetime)
                or not timedelta(0) <= request.read_time - requested < request_age):
            return
        from runtime_control import RUNTIME, audit_event, read_json, service_module_enabled, write_json
        runtime = read_json("runtime.json")
        updates_enabled = service_module_enabled("checker_updates")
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
        if ping.get("action") == "update" and not updates_enabled:
            fields["result"] = "Checker update checks are disabled"
            audit_event("remote_update_request_disabled", request_id=ping.get("request_id"))
        elif ping.get("action") == "update" and fields["managed"]:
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
        log_operation_error("read or update Home Lab version mailbox", error)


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


def parse_interval_command(values):
    """Parse a shared feed interval and zero or more per-feed pairs."""
    if not values:
        return {"mode": "show"}

    interval = None
    start = 0
    try:
        interval = int(values[0])
    except ValueError:
        pass
    else:
        if not 1 <= interval <= 1800:
            raise ValueError("Interval must be from 1 to 1800 seconds")
        start = 1

    remaining = values[start:]
    if len(remaining) % 2:
        raise ValueError(
            "Use --interval [default-seconds] [feed seconds|default ...]; "
            "examples: --interval 5, --interval placement 60"
        )
    feed_intervals = {}
    for index in range(0, len(remaining), 2):
        name = INTERVAL_FEEDS.get(remaining[index].casefold())
        if not name:
            raise ValueError("Feed must be notices, placement, or internship")
        if name in feed_intervals:
            raise ValueError(f"Feed {remaining[index]} was specified more than once")
        raw_value = remaining[index + 1]
        if raw_value.casefold() == "default":
            feed_intervals[name] = None
            continue
        try:
            value = int(raw_value)
        except ValueError as error:
            raise ValueError("Feed interval must be 'default' or a whole number from 1 to 1800") from error
        if not 1 <= value <= 1800:
            raise ValueError("Feed interval must be from 1 to 1800 seconds")
        feed_intervals[name] = value
    if interval is None and not feed_intervals:
        raise ValueError("Use --interval [default-seconds] [feed seconds|default ...]")
    return {"mode": "set", "interval": interval, "feed_intervals": feed_intervals}


def format_interval_settings(config):
    """Render only the effective polling intervals and feed switch states."""
    config = config if isinstance(config, dict) else {}
    default = config.get("interval", 5)
    if type(default) is not int or not 1 <= default <= 1800:
        default = 5
    overrides = config.get("feed_intervals", {})
    if not isinstance(overrides, dict):
        overrides = {}
    switches = config.get("feeds", {})
    if not isinstance(switches, dict):
        switches = {}
    lines = [f"Default interval: {default} seconds"]
    for name in FEED_NAMES:
        override = overrides.get(name)
        if type(override) is int and 1 <= override <= 1800:
            interval, source = override, "override"
        else:
            interval, source = default, "default"
        state = "paused" if switches.get(name, True) is False else "enabled"
        lines.append(f"{FEED_LABELS[name]}: {interval} seconds ({source}; {state})")
    return "\n".join(lines)


def parse_control_command(command, values, duration_seconds=None):
    """Parse power, cadence, and module commands into validated control updates."""
    if command == "power":
        if values == ["status"]:
            if duration_seconds is not None:
                raise ValueError("--power status does not accept a duration")
            return {"kind": "power", "action": "status"}
        if values == ["on"]:
            if duration_seconds is not None:
                raise ValueError("--power on does not accept a duration")
            return {"kind": "power", "action": "on"}
        if values == ["off"]:
            if duration_seconds is not None and not 15 <= duration_seconds <= MAX_TIMED_CONTROL_SECONDS:
                raise ValueError("Timed pauses must be from 15 seconds to 30 days")
            return {"kind": "power", "action": "off", "duration_seconds": duration_seconds}
        raise ValueError("Use --power status, --power on, or --power off [--for seconds]")

    if command == "cadence":
        if duration_seconds is not None:
            raise ValueError("Cadence commands do not accept a duration")
        if not values:
            return {"kind": "cadence", "action": "list"}
        if len(values) != 2:
            raise ValueError("Use --cadence <name> <seconds>")
        aliases = {
            "power-mailbox": "power_mailbox", "power_mailbox": "power_mailbox",
            "mailboxes": "mailboxes", "admin-mailboxes": "mailboxes",
            "admin_mailboxes": "mailboxes", "heartbeat": "heartbeat",
            "app-versions": "app_versions", "app-version-checks": "app_versions",
            "app_versions": "app_versions", "checker-updates": "checker_updates",
            "self-updates": "checker_updates", "checker_updates": "checker_updates",
        }
        name = aliases.get(values[0].casefold())
        if not name:
            raise ValueError("Unknown cadence; use --cadence with power-mailbox, mailboxes, heartbeat, app-versions, or checker-updates")
        try:
            seconds = int(values[1])
        except ValueError as error:
            raise ValueError("Cadence must be a whole number of seconds") from error
        from runtime_control import SERVICE_CADENCE_BOUNDS
        _, minimum, maximum = SERVICE_CADENCE_BOUNDS[name]
        if not minimum <= seconds <= maximum:
            raise ValueError(f"{values[0]} cadence must be from {minimum} to {maximum} seconds")
        return {"kind": "cadence", "action": "set", "name": name, "seconds": seconds}

    if command == "module":
        if not values:
            if duration_seconds is not None:
                raise ValueError("Module list does not accept a duration")
            return {"kind": "module", "action": "list"}
        if len(values) != 2:
            raise ValueError("Use --module <name> on|off [--for seconds]")
        aliases = {
            "mailboxes": "mailboxes", "admin-mailboxes": "mailboxes",
            "admin_mailboxes": "mailboxes", "heartbeat": "heartbeat",
            "app-versions": "app_versions", "app-version-checks": "app_versions",
            "app_versions": "app_versions", "checker-updates": "checker_updates",
            "self-updates": "checker_updates", "checker_updates": "checker_updates",
        }
        name = aliases.get(values[0].casefold())
        action = values[1].casefold()
        if not name or action not in {"on", "off"}:
            raise ValueError("Use --module <mailboxes|heartbeat|app-versions|checker-updates> on|off")
        if duration_seconds is not None:
            if action != "off":
                raise ValueError("A duration can only be used when turning a module off")
            if not 15 <= duration_seconds <= MAX_TIMED_CONTROL_SECONDS:
                raise ValueError("Timed module pauses must be from 15 seconds to 30 days")
        return {"kind": "module", "name": name, "action": action,
                "duration_seconds": duration_seconds}

    raise ValueError("Unknown control command")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--key", required=True, type=Path)
    parser.add_argument("--database", default="checker-status")
    action = parser.add_mutually_exclusive_group()
    action.add_argument("--version", action="store_true", help="Ask which checker release the homelab is running.")
    action.add_argument("--update", action="store_true", help="Ask the homelab to check GitHub for an update now.")
    action.add_argument("--restart-worker", action="store_true", help="Restart the worker without restarting the service.")
    action.add_argument("--defaults", action="store_true", help="Restore five-second polling with all feeds enabled.")
    action.add_argument("--stats", action="store_true", help="Retrieve statistics, settings and update progress.")
    action.add_argument("--logs", choices=("recent", "all"), help="Download recent or seven-day logs.")
    action.add_argument("--power", nargs="?", const="status", choices=("status", "on", "off"),
                        help="Ask the Home Lab for power status, or queue --power on/off.")
    action.add_argument("--module", nargs="*", metavar="VALUE",
                        help="Ask the Home Lab for module status, or use NAME on|off.")
    action.add_argument("--cadence", nargs="*", metavar="VALUE",
                        help="Ask the Home Lab for cadence status, or use NAME SECONDS.")
    parser.add_argument("--format", dest="output_format", choices=("text", "json"),
                        default="text",
                        help="Choose text or JSON output for --power status (default: text).")
    action.add_argument("--interval", nargs="*", metavar="VALUE",
                        help="Read intervals, or set a default and/or FEED SECONDS pairs.")
    parser.add_argument("--feed", action="append",
                        help=("Persist a feed switch, e.g. placement=off or "
                              "placement_company=off; internship=on or "
                              "internship_company=on."))
    parser.add_argument("--for", dest="duration_seconds", type=int,
                        help="Apply an off state for this many seconds (15 to 2,592,000).")
    parser.add_argument("--output", help="Destination ZIP for downloaded logs.")
    args = parser.parse_args()
    args.interval_command = None
    args.control_command = None
    control_flags = sum(value is not None for value in (args.power, args.module, args.cadence))
    if control_flags > 1:
        parser.error("Use only one of --power, --module or --cadence at a time")
    if args.output_format == "json" and args.power != "status":
        parser.error("--format json is supported only with --power status")
    if args.power is not None:
        try:
            args.control_command = parse_control_command("power", [args.power], args.duration_seconds)
        except ValueError as error:
            parser.error(str(error))
    elif args.module is not None:
        try:
            args.control_command = parse_control_command("module", args.module, args.duration_seconds)
        except ValueError as error:
            parser.error(str(error))
    elif args.cadence is not None:
        try:
            args.control_command = parse_control_command("cadence", args.cadence, args.duration_seconds)
        except ValueError as error:
            parser.error(str(error))
    elif args.interval is not None:
        if args.duration_seconds is not None:
            parser.error("--for is only valid for power or module off commands")
        try:
            args.interval_command = parse_interval_command(args.interval)
        except ValueError as error:
            parser.error(str(error))
        if (args.version or args.update or args.restart_worker or args.defaults or args.stats or args.logs
                or (args.feed and args.interval_command["mode"] == "show")):
            parser.error("Use --interval by itself when reading settings")
    elif args.duration_seconds is not None:
        parser.error("--for is only valid for power or module off commands")
    if args.feed and (args.version or args.update or args.stats or args.logs or args.restart_worker or args.defaults):
        parser.error("Feed switches can be combined only with an interval change")
    if args.defaults and args.feed:
        parser.error("--defaults cannot be combined with feed switches")

    try:
        args.mailbox_timeout_seconds = TIMEOUT_SECONDS
        client, ref = mailbox(args.key, args.database)
        if args.control_command is None:
            available, mailbox_interval, reason = remote_mailbox_policy(client)
            if not available:
                parser.exit(1, reason + "\n")
            args.admin_mailbox_seconds = mailbox_interval
            args.mailbox_timeout_seconds = max(TIMEOUT_SECONDS, mailbox_interval + 30)
        else:
            args.admin_mailbox_seconds = None
        if (args.interval_command is not None or args.control_command is not None or args.stats
                or args.logs or args.feed or args.restart_worker or args.defaults):
            from remote_commands import execute
            return execute(client, args)
        ref = mailbox_ref(client, "update" if args.update else "status")
        existing = ref.get(**RPC_OPTIONS)
        current = existing.to_dict() or {}
        requested = current.get("requested_at")
        busy = current.get("state") in {"pending", "running"}
        if busy and isinstance(requested, datetime):
            busy = datetime.now(timezone.utc) - requested < timedelta(
                seconds=max(90, (args.admin_mailbox_seconds or 15) + 90)
            )
        if busy:
            mailbox_name = "update" if args.update else "status"
            parser.exit(1, f"The {mailbox_name} mailbox is busy with request {current.get('request_id', 'unknown')}. Retry after it finishes.\n")
        request_id = uuid4().hex
        start = time.monotonic()
        requested_action = "update" if args.update else "version" if args.version else "status"
        # Firestore update() retains omitted fields, so clear the old reply.
        request = status_mailbox_request(request_id, requested_action)
        try:
            if existing.exists:
                ref.update(
                    fresh_mailbox_request_fields(request, current),
                    option=client.write_option(last_update_time=existing.update_time),
                    **RPC_OPTIONS,
                )
            else:
                ref.create(request, **RPC_OPTIONS)
        except (AlreadyExists, FailedPrecondition):
            parser.exit(1, f"A newer {('update' if args.update else 'status')} request arrived; retry when it finishes.\n")
        while time.monotonic() - start < args.mailbox_timeout_seconds:
            reply = ref.get(**RPC_OPTIONS).to_dict() or {}
            if reply.get("request_id") != request_id:
                parser.exit(1, "A newer request replaced this mailbox request. Retry when it finishes.\n")
            if mailbox_reply_ready(reply, request_id):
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
                feeds = reply.get("feeds")
                if not isinstance(feeds, dict):
                    feeds = {}
                for name, info in feeds.items():
                    print(f"{name}: {'checking' if info.get('enabled', True) else 'manually paused'}")
                    print(f"  Last successful poll: {format_ist(info['last_success'])}")
                    print(f"  Consecutive failures: {info['consecutive_failures']}")
                    print(f"  Last accepted push:   {format_ist(info.get('last_push_accepted'))}")
                return 0
            time.sleep(1)
        parser.exit(1, f"No reply within {args.mailbox_timeout_seconds}s. Check the homelab process and Firestore access.\n")
    except ValueError as error:
        parser.exit(1, f"{error}\n")
    except Exception as error:
        parser.exit(1, f"Firestore ping failed: {type(error).__name__}. Check the key, database and IAM.\n")


if __name__ == "__main__":
    raise SystemExit(main())

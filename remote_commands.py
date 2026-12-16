"""Send a private administrative request to the managed homelab."""
import base64
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
import time
from uuid import uuid4
from google.cloud.firestore import SERVER_TIMESTAMP
from google.api_core.exceptions import AlreadyExists, FailedPrecondition
from runtime_control import COMMAND_LEASE_SECONDS


def json_value(value):
    if isinstance(value, datetime):
        ist = timezone(timedelta(hours=5, minutes=30))
        return value.astimezone(ist).isoformat(timespec="seconds") + " IST"
    raise TypeError(f"Cannot serialize {type(value).__name__}")


def format_seconds(seconds):
    days, remainder = divmod(seconds, 86400)
    hours, remainder = divmod(remainder, 3600)
    minutes, secs = divmod(remainder, 60)
    parts = []
    for value, singular in ((days, "day"), (hours, "hour"), (minutes, "min"), (secs, "sec")):
        if value:
            parts.append(f"{value} {singular}" + ("s" if singular in {"day", "hour"} and value != 1 else ""))
    human = " ".join(parts) or "0 sec"
    if seconds < 60:
        return f"{seconds} sec"
    return f"{seconds} sec ({human})"


def _snapshot_time(snapshot):
    value = getattr(snapshot, "read_time", None)
    if not isinstance(value, datetime):
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.timestamp()


def _power_config(data, *, now=None):
    from runtime_control import normalize_service_config

    return normalize_service_config(data, now=now)


def _format_power_status(data, *, now=None):
    desired = data.get("desired_state", "active")
    applied = data.get("applied_state", "unknown")
    config = _power_config(data, now=now)
    power_interval = config["cadences"]["power_mailbox"]
    resume_at = data.get("resume_at")
    lines = [f"Home Lab: {desired} (currently applied: {applied})"]
    if data.get("request_id") and data.get("applied_request_id") != data.get("request_id"):
        request = data.get("last_control", {})
        target = f" {request['target']}" if request.get("target") else ""
        details = ""
        if type(request.get("duration_seconds")) is int:
            details = f" for {format_seconds(request['duration_seconds'])}"
        lines.append(
            f"Pending command: {request.get('kind', 'control')}{target} "
            f"{request.get('action', '')}{details}".strip()
        )
    if isinstance(resume_at, datetime):
        lines.append(f"Scheduled resume: {json_value(resume_at)}")
    elif desired == "paused":
        duration = data.get("power_resume_after_seconds")
        if type(duration) is int and duration > 0:
            lines.append(f"Scheduled resume: {format_seconds(duration)} after the supervisor applies the pause")
        else:
            lines.append("Scheduled resume: none (--power on required)")
    lines.append(f"Power mailbox check: {format_seconds(power_interval)}")
    lines.append("Modules:")
    for name in ("mailboxes", "heartbeat", "app_versions", "checker_updates"):
        label = {
            "mailboxes": "Admin mailboxes", "heartbeat": "Heartbeat",
            "app_versions": "App version checks", "checker_updates": "Checker updates",
        }[name]
        state = "on" if config["modules"][name] else "off"
        resume = config["module_resume_at"].get(name)
        if resume:
            state += f" until {json_value(datetime.fromtimestamp(resume, timezone.utc))}"
        else:
            duration = (data.get("module_resume_after_seconds", {}) or {}).get(name)
            if type(duration) is int and duration > 0:
                state += f"; resumes {format_seconds(duration)} after apply"
        lines.append(f"  {label}: {state}")
    lines.append("Cadences:")
    labels = {
        "mailboxes": "Admin mailboxes", "heartbeat": "Heartbeat",
        "app_versions": "App version checks", "checker_updates": "Checker updates",
    }
    for name, label in labels.items():
        lines.append(f"  {label}: {format_seconds(config['cadences'][name])}")
    return "\n".join(lines)


def _json_timestamp(value):
    if not isinstance(value, datetime):
        return None
    value = value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _power_status_json(response, mailbox_data):
    pending = bool(response.get("request_id") and
                   response.get("request_id") != response.get("applied_request_id"))
    last_control = mailbox_data.get("last_control")
    modules = response["modules"]
    resumes = response.get("module_resume_at", {})
    resume_after = response.get("module_resume_after_seconds", {})
    module_rows = {
        name: {
            "enabled": modules[name],
            "resume_at": _json_timestamp(resumes.get(name)) if isinstance(resumes, dict) else None,
            "resume_after_apply_seconds": (
                resume_after.get(name) if isinstance(resume_after, dict)
                and type(resume_after.get(name)) is int else None
            ),
        }
        for name in ("mailboxes", "heartbeat", "app_versions", "checker_updates")
    }
    return {
        "schema_version": 1,
        "status_request_id": mailbox_data.get("status_response_request_id"),
        "observed_at": _json_timestamp(mailbox_data.get("status_responded_at")),
        "desired_state": response["desired_state"],
        "applied_state": response["applied_state"],
        "pending": pending,
        "pending_command": last_control if pending and isinstance(last_control, dict) else None,
        "power": {
            "resume_at": _json_timestamp(response.get("resume_at")),
            "resume_after_apply_seconds": (
                response.get("power_resume_after_seconds")
                if type(response.get("power_resume_after_seconds")) is int else None
            ),
        },
        "modules": module_rows,
        "cadences_seconds": response["cadences"],
    }


def _request_control_status(client, ref, kind, output_format="text"):
    """Ask the running supervisor for its applied power/module/cadence state."""
    options = {"timeout": 5, "retry": None}
    request_id = uuid4().hex
    snapshot = ref.get(**options)
    current = snapshot.to_dict() or {}
    config = _power_config(current, now=_snapshot_time(snapshot))
    timeout = config["cadences"]["power_mailbox"] + 30
    fields = {
        "status_request_id": request_id,
        "status_request_kind": kind,
        "status_requested_at": SERVER_TIMESTAMP,
        "status_response_request_id": None,
        "status_responded_at": None,
        "status_response": None,
    }
    if snapshot.exists:
        ref.update(fields, option=client.write_option(last_update_time=snapshot.update_time), **options)
    else:
        ref.create(fields, **options)

    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        latest = ref.get(**options)
        data = latest.to_dict() or {}
        if data.get("status_request_id") != request_id:
            raise ValueError("A newer status request replaced this one; retry the command.")
        if data.get("status_response_request_id") == request_id:
            response = data.get("status_response")
            from runtime_control import SERVICE_CADENCE_BOUNDS, SERVICE_MODULES
            if (not isinstance(response, dict)
                    or not isinstance(response.get("desired_state"), str)
                    or response.get("desired_state") not in {"active", "paused"}
                    or not isinstance(response.get("applied_state"), str)
                    or response.get("applied_state") not in {"active", "paused"}
                    or not isinstance(response.get("modules"), dict)
                    or not isinstance(response.get("cadences"), dict)
                    or any(name not in response["modules"] for name in SERVICE_MODULES)
                    or any(name not in response["cadences"] for name in SERVICE_CADENCE_BOUNDS)):
                raise ValueError("The Home Lab returned an incomplete control-status reply.")
            if output_format == "json":
                print(json.dumps(_power_status_json(response, data), sort_keys=True))
            else:
                print(_format_power_status(response, now=_snapshot_time(latest)))
            return 0
        time.sleep(2)
    raise ValueError(
        f"No power-status reply from the Home Lab within {format_seconds(timeout)}. "
        "Check that its supervisor is running and can access Firestore."
    )


def execute_control(client, control, output_format="text"):
    """Read or update the supervisor-owned power/config document."""
    from checker_status import mailbox_ref
    options = {"timeout": 5, "retry": None}
    ref = mailbox_ref(client, "power")
    kind = control["kind"]

    if ((kind == "power" and control["action"] == "status")
            or control.get("action") == "list"):
        return _request_control_status(client, ref, kind, output_format)

    for _ in range(3):
        snapshot = ref.get(**options)
        current = snapshot.to_dict() or {}
        config = _power_config(current, now=_snapshot_time(snapshot))
        current_poll_interval = config["cadences"]["power_mailbox"]
        request_id = uuid4().hex
        last_control = {
            "kind": kind, "action": control["action"],
            "target": control.get("name"),
        }
        if control.get("duration_seconds") is not None:
            last_control["duration_seconds"] = control["duration_seconds"]
        if control.get("seconds") is not None:
            last_control["seconds"] = control["seconds"]
        fields = {
            "request_id": request_id,
            "last_control": last_control,
            "requested_at": SERVER_TIMESTAMP,
            "updated_at": SERVER_TIMESTAMP,
        }
        timer_starts_after_apply = False
        if kind == "power":
            if control["action"] == "on":
                fields.update(desired_state="active", resume_at=None,
                              power_resume_after_seconds=None,
                              forced_resume_cleanup_pending=True)
            else:
                fields["desired_state"] = "paused"
                fields["resume_at"] = None
                fields["power_resume_after_seconds"] = control.get("duration_seconds")
                fields["forced_resume_cleanup_pending"] = False
                timer_starts_after_apply = control.get("duration_seconds") is not None
        elif kind == "cadence":
            config["cadences"][control["name"]] = control["seconds"]
            fields["cadences"] = config["cadences"]
        else:
            name = control["name"]
            enabled = control["action"] == "on"
            config["modules"][name] = enabled
            config["module_resume_at"].pop(name, None)
            pending_timers = current.get("module_resume_after_seconds", {})
            pending_timers = dict(pending_timers) if isinstance(pending_timers, dict) else {}
            pending_timers.pop(name, None)
            duration = control.get("duration_seconds")
            if not enabled and duration is not None:
                pending_timers[name] = duration
                timer_starts_after_apply = True
            fields["modules"] = config["modules"]
            fields["module_resume_at"] = {
                key: datetime.fromtimestamp(value, timezone.utc)
                for key, value in config["module_resume_at"].items()
            }
            fields["module_resume_after_seconds"] = pending_timers
        try:
            if snapshot.exists:
                ref.update(fields, option=client.write_option(last_update_time=snapshot.update_time), **options)
            else:
                ref.create(fields, **options)
            detail = (" Timed duration starts when the supervisor applies the change."
                      if timer_starts_after_apply else "")
            print(f"Queued. Supervisor checks within {format_seconds(current_poll_interval)}; `--power status` shows when it is applied.{detail}")
            return 0
        except (FailedPrecondition, AlreadyExists):
            continue
    raise ValueError("Power settings changed while saving; retry the command")


def execute(client, args):
    control = getattr(args, "control_command", None)
    if control is not None:
        return execute_control(client, control, getattr(args, "output_format", "text"))
    options = {"timeout": 5, "retry": None}
    request_id = uuid4().hex
    command = {"request_id": request_id, "state": "pending", "requested_at": SERVER_TIMESTAMP}
    interval_command = getattr(args, "interval_command", None)
    read_intervals = isinstance(interval_command, dict) and interval_command.get("mode") == "show"
    if args.restart_worker:
        mailbox_name = "worker"
        command.update(action="restart_worker")
    elif args.logs:
        mailbox_name = "logs"
        command.update(action="logs", range=args.logs)
    elif args.stats or read_intervals:
        mailbox_name = "stats"
        command.update(action="stats")
    else:
        mailbox_name = "settings"
        command.update(action="settings")
        if args.defaults: command["reset"] = True
        if isinstance(interval_command, dict):
            if interval_command.get("mode") == "set":
                if interval_command.get("interval") is not None:
                    command["interval"] = interval_command["interval"]
                if interval_command.get("feed_intervals"):
                    command["feed_intervals"] = interval_command["feed_intervals"]
        if args.feed:
            from checker_status import INTERVAL_FEEDS
            feeds = {}
            for entry in args.feed:
                name, _, value = entry.partition("=")
                canonical_name = INTERVAL_FEEDS.get(name.casefold())
                if canonical_name is None or value not in {"on", "off"}:
                    raise ValueError(
                        "Use --feed notices=on/off, placement=on/off "
                        "(or placement_company=on/off), or internship=on/off "
                        "(or internship_company=on/off)"
                    )
                if canonical_name in feeds:
                    raise ValueError(f"Feed {canonical_name} was specified more than once")
                feeds[canonical_name] = value == "on"
            command["feeds"] = feeds
    from checker_status import fresh_mailbox_request_fields, mailbox_ref
    ref = mailbox_ref(client, mailbox_name)
    previous_snapshot = ref.get(**options)
    previous = previous_snapshot.to_dict() or {}
    if mailbox_name == "logs":
        prior_result = previous.get("result", {})
        command["previous_chunks"] = int(prior_result.get("chunks", 0)) if isinstance(prior_result, dict) else 0
        command["chunks_available"] = False
    state = previous.get("state")
    busy = state in {"pending", "running"}
    if busy:
        started = previous.get("started_at") if state == "running" else None
        requested = started if isinstance(started, datetime) else previous.get("requested_at")
        if isinstance(requested, datetime):
            requested = requested if requested.tzinfo else requested.replace(tzinfo=timezone.utc)
            mailbox_wait = max(0, getattr(args, "mailbox_timeout_seconds", 0))
            threshold = (
                max(COMMAND_LEASE_SECONDS + 60, mailbox_wait + 60)
                if state == "running"
                else max(180, mailbox_wait + 60)
            )
            snapshot_time = _snapshot_time(previous_snapshot)
            now_seconds = time.time() if snapshot_time is None else snapshot_time
            busy = now_seconds - requested.timestamp() < threshold
    if busy:
        raise ValueError(f"The {mailbox_name} mailbox is already busy; retry after its current request finishes")
    try:
        if previous_snapshot.exists:
            # Clear every old field omitted by this request while retaining the
            # update-time guard against concurrent mailbox submissions.
            ref.update(fresh_mailbox_request_fields(command, previous),
                       option=client.write_option(last_update_time=previous_snapshot.update_time),
                       **options)
        else:
            ref.create(command, **options)
    except (FailedPrecondition, AlreadyExists) as error:
        raise ValueError(f"A newer {mailbox_name} request arrived; retry after it finishes") from error
    print("Request sent. Waiting for the managed homelab...")
    wait_seconds = max(180, getattr(args, "mailbox_timeout_seconds", 0))
    deadline = time.monotonic() + wait_seconds
    while time.monotonic() < deadline:
        data = ref.get(**options).to_dict() or {}
        if data.get("request_id") != request_id:
            raise ValueError(f"A newer request replaced the {mailbox_name} mailbox request; retry after it finishes")
        if data.get("state") == "complete":
            result = data.get("result", {})
            if args.logs:
                chunks = []
                snapshots = []
                chunk_ref = ref.collection("chunks")
                for index in range(result["chunks"]):
                    document = chunk_ref.document(f"{index:04d}")
                    snapshot = document.get(**options)
                    chunks.append(snapshot.to_dict()["data"])
                    snapshots.append((document, snapshot.update_time))
                latest = ref.get(**options)
                if latest.to_dict().get("request_id") != request_id:
                    raise ValueError("A newer log export replaced this download; retry after it finishes")
                path = Path(args.output or "checker-logs.zip")
                path.write_bytes(base64.b64decode("".join(chunks), validate=True))
                # Clear the private export payload after download; keep the named mailbox history visible.
                # An atomic batch must still own both the mailbox and every chunk.
                # A replacement request makes the entire cleanup fail without edits.
                batch = client.batch()
                for document, updated in snapshots:
                    batch.update(
                        document, {"data": "", "cleared_at": SERVER_TIMESTAMP},
                        option=client.write_option(last_update_time=updated),
                    )
                batch.update(ref, {"downloaded_at": SERVER_TIMESTAMP, "chunks_available": False},
                             option=client.write_option(last_update_time=latest.update_time))
                try:
                    batch.commit(**options)
                except FailedPrecondition:
                    # The coherent old archive was saved; leave a newer export alone.
                    pass
                print(f"Saved private log archive: {path.resolve()}")
            else:
                if interval_command is not None:
                    from checker_status import format_interval_settings
                    settings_result = result.get("settings", {}) if read_intervals else result
                    requested_overrides = (
                        interval_command.get("feed_intervals", {})
                        if interval_command.get("mode") == "set" else {}
                    )
                    raw_overrides = settings_result.get("feed_intervals")
                    returned_overrides = raw_overrides if isinstance(raw_overrides, dict) else {}
                    mismatch = bool(requested_overrides) and not isinstance(raw_overrides, dict)
                    mismatch = mismatch or any(
                        (name in returned_overrides) if requested is None
                        else returned_overrides.get(name) != requested
                        for name, requested in requested_overrides.items()
                    )
                    if mismatch:
                        raise ValueError(
                            "The Home Lab did not confirm the per-feed interval. "
                            "It may be running an older Checker; update the Home Lab before using this setting."
                        )
                    print(format_interval_settings(settings_result))
                else:
                    print(json.dumps(result, indent=2, default=json_value))
            return 0
        if data.get("state") in {"failed", "expired"}:
            raise ValueError(data.get("error", data["state"]))
        time.sleep(2)
    raise ValueError(
        f"No final reply within {format_seconds(wait_seconds)}. Request ID: {ref.id}"
    )

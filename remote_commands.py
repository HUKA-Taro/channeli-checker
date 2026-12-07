"""Send a private administrative request to the managed homelab."""
import base64
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
import time
from uuid import uuid4
from google.cloud.firestore import SERVER_TIMESTAMP
from google.api_core.exceptions import FailedPrecondition


def json_value(value):
    if isinstance(value, datetime):
        ist = timezone(timedelta(hours=5, minutes=30))
        return value.astimezone(ist).isoformat(timespec="seconds") + " IST"
    raise TypeError(f"Cannot serialize {type(value).__name__}")


def execute(client, args):
    options = {"timeout": 5, "retry": None}
    request_id = uuid4().hex
    command = {"request_id": request_id, "state": "pending", "requested_at": SERVER_TIMESTAMP}
    if args.restart_worker:
        mailbox_name = "worker"
        command.update(action="restart_worker")
    elif args.logs:
        mailbox_name = "logs"
        command.update(action="logs", range=args.logs)
    elif args.stats:
        mailbox_name = "stats"
        command.update(action="stats")
    else:
        mailbox_name = "settings"
        command.update(action="settings")
        if args.defaults: command["reset"] = True
        if args.interval is not None: command["interval"] = args.interval
        feed_intervals = getattr(args, "parsed_feed_intervals", None)
        if feed_intervals is None:
            feed_intervals = {}
            for entry in getattr(args, "feed_interval", None) or ():
                name, separator, raw_value = entry.partition("=")
                if not separator:
                    raise ValueError("Use --feed-interval feed=seconds or feed=default")
                if raw_value.casefold() == "default":
                    feed_intervals[name] = None
                else:
                    try:
                        feed_intervals[name] = int(raw_value)
                    except ValueError as error:
                        raise ValueError("Feed interval must be default or a whole number") from error
        if feed_intervals:
            command["feed_intervals"] = feed_intervals
        if args.feed:
            feeds = {}
            for entry in args.feed:
                name, _, value = entry.partition("=")
                if name not in {"notices", "placement_company", "internship_company"} or value not in {"on", "off"}:
                    raise ValueError("Use --feed notices=on/off, placement_company=on/off or internship_company=on/off")
                feeds[name] = value == "on"
            command["feeds"] = feeds
    from checker_status import mailbox_ref
    ref = mailbox_ref(client, mailbox_name)
    previous = ref.get(**options).to_dict() or {}
    if mailbox_name == "logs":
        prior_result = previous.get("result", {})
        command["previous_chunks"] = int(prior_result.get("chunks", 0)) if isinstance(prior_result, dict) else 0
        command["chunks_available"] = False
    busy = previous.get("state") in {"pending", "running"}
    requested = previous.get("requested_at")
    if busy and requested is not None:
        busy = isinstance(requested, datetime) and datetime.now(timezone.utc) - requested < timedelta(seconds=180)
    if busy:
        raise ValueError(f"The {mailbox_name} mailbox is already busy; retry after its current request finishes")
    ref.set(command, **options)
    print("Request sent. Waiting for the managed homelab...")
    deadline = time.monotonic() + 180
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
                print(json.dumps(result, indent=2, default=json_value))
            return 0
        if data.get("state") in {"failed", "expired"}:
            raise ValueError(data.get("error", data["state"]))
        time.sleep(2)
    raise ValueError(f"No final reply within 180 seconds. Request ID: {ref.id}")

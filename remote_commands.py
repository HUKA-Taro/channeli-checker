"""Send a private administrative request to the managed homelab."""
import base64
import json
from pathlib import Path
import time
from uuid import uuid4
from google.cloud.firestore import SERVER_TIMESTAMP


def execute(client, args):
    options = {"timeout": 5, "retry": None}
    command = {"state": "pending", "requested_at": SERVER_TIMESTAMP}
    if args.restart_worker:
        command.update(action="restart_worker")
    elif args.logs:
        command.update(action="logs", range=args.logs)
    elif args.stats:
        command.update(action="stats")
    else:
        command.update(action="settings")
        if args.defaults: command["reset"] = True
        if args.interval is not None: command["interval"] = args.interval
        if args.feed:
            feeds = {}
            for entry in args.feed:
                name, _, value = entry.partition("=")
                if name not in {"notices", "placement_company", "internship_company"} or value not in {"on", "off"}:
                    raise ValueError("Use --feed notices=on/off, placement_company=on/off or internship_company=on/off")
                feeds[name] = value == "on"
            command["feeds"] = feeds
    ref = client.collection("checker_commands").document(uuid4().hex)
    ref.set(command, **options)
    print("Request sent. Waiting for the managed homelab...")
    deadline = time.monotonic() + 180
    while time.monotonic() < deadline:
        data = ref.get(**options).to_dict() or {}
        if data.get("state") == "complete":
            result = data.get("result", {})
            if args.logs:
                chunks = []
                for index in range(result["chunks"]):
                    chunks.append(ref.collection("log_chunks").document(str(index)).get(**options).to_dict()["data"])
                path = Path(args.output or f"checker-logs-{ref.id}.zip")
                path.write_bytes(base64.b64decode("".join(chunks)))
                # Remove private exports after successful retrieval.
                for index in range(result["chunks"]):
                    ref.collection("log_chunks").document(str(index)).delete(**options)
                print(f"Saved private log archive: {path.resolve()}")
            else:
                print(json.dumps(result, indent=2))
            ref.delete(**options)
            return 0
        if data.get("state") in {"failed", "expired"}:
            raise ValueError(data.get("error", data["state"]))
        time.sleep(2)
    raise ValueError(f"No final reply within 180 seconds. Request ID: {ref.id}")

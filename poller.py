import time
import threading
from pathlib import Path
from runtime_control import RUNTIME, audit_event, enabled, feed_interval, log_operation_error, metric, settings

import hashlib
import json
import logging
import os
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from uuid import uuid4

import firebase_admin
import requests
from firebase_admin import credentials, messaging
from google.api_core.exceptions import AlreadyExists
from google.cloud.firestore import Client

NOTICE_TOPIC = "noticeboard_v2_alerts"
PLACEMENT_TOPIC = "placement_v2_alerts"
INTERNSHIP_TOPIC = "placement_v2_internship_alerts"
REQUEST_TIMEOUT = 10
MAX_BACKOFF = 30
FIRESTORE_DATABASE = "checker-status"
HISTORY_APPS = {
    "notices": "noticeboardv2",
    "placement_company": "placementv2",
    "internship_company": "placementv2",
}


def now():
    return datetime.now(timezone.utc)


def parse_time(value):
    try:
        parsed = datetime.fromisoformat(value)
        return parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed
    except (TypeError, ValueError):
        return datetime.min.replace(tzinfo=timezone.utc)


def load_state(blob):
    try:
        state = json.loads(blob.download_blob().readall())
    except FileNotFoundError:
        return {"feeds": {}}
    except (UnicodeDecodeError, ValueError) as error:
        log_operation_error("read local feed snapshot", error)
        return {"feeds": {}}

    if not isinstance(state, dict):
        logging.warning("Snapshot has an invalid shape; starting a new baseline")
        return {"feeds": {}}
    saved_feeds = state.get("feeds", {})
    if not isinstance(saved_feeds, dict):
        logging.warning("Snapshot feed state is invalid; starting a new baseline")
        return {"feeds": {}}

    feeds = {}
    for name, saved in saved_feeds.items():
        if not isinstance(saved, dict):
            logging.warning("Snapshot entry for %s is invalid; re-baselining that feed", name)
            continue
        valid = dict(saved)
        records = valid.get("records")
        if "records" in valid and (
            not isinstance(records, dict)
            or any(not isinstance(record, dict) for record in records.values())
        ):
            valid.pop("records", None)
            logging.warning("Snapshot records for %s are invalid; re-baselining that feed", name)
        etag = valid.get("etag")
        if etag is not None and not isinstance(etag, str):
            valid.pop("etag", None)
            logging.warning("Snapshot ETag for %s is invalid; clearing it", name)
        retry_count = valid.get("retry_count", 0)
        if type(retry_count) is not int or retry_count < 0:
            valid["retry_count"] = 0
            valid.pop("retry_until", None)
            logging.warning("Snapshot retry state for %s is invalid; clearing its backoff", name)
        feeds[name] = valid
    return {**state, "feeds": feeds}


def notification_history_document(title, body, feed, created_at=None):
    """Build the broadcast history payload for one app and feed."""
    if feed not in HISTORY_APPS:
        raise ValueError(f"Unknown notification history feed: {feed}")
    created_at = created_at or now()
    return {
        "schema_version": 1,
        "title": title,
        "body": body,
        "feed": feed,
        "source": "checker",
        "created_at": created_at,
        "history_expires_at": created_at + timedelta(days=7),
        "pinned": False,
        "pin_expires_at": None,
    }


def notification_history_retention_ids(records, current=None, limit=100):
    """Choose recent live history and active pins, prioritizing active pins."""
    current = current or now()
    eligible = []
    for record_id, data in records:
        if not isinstance(data, dict):
            continue
        created = data.get("created_at")
        expires = data.get("history_expires_at")
        pin_expires = data.get("pin_expires_at")
        if isinstance(created, datetime) and created.tzinfo is None:
            created = created.replace(tzinfo=timezone.utc)
        if isinstance(expires, datetime) and expires.tzinfo is None:
            expires = expires.replace(tzinfo=timezone.utc)
        if isinstance(pin_expires, datetime) and pin_expires.tzinfo is None:
            pin_expires = pin_expires.replace(tzinfo=timezone.utc)
        active_pin = data.get("pinned") is True and isinstance(pin_expires, datetime) and pin_expires > current
        live_history = isinstance(expires, datetime) and expires > current
        if active_pin or live_history:
            eligible.append((record_id, active_pin, created if isinstance(created, datetime) else datetime.min.replace(tzinfo=timezone.utc)))
    eligible.sort(key=lambda item: (item[1], item[2]), reverse=True)
    return {record_id for record_id, _pinned, _created in eligible[:limit]}


def prune_notification_history(client, app_id):
    collection = (client.collection("notification_history").document(app_id)
                  .collection("items"))
    current = now()
    ranked = []
    batch = client.batch()
    batch_count = 0

    def delete(document):
        nonlocal batch, batch_count
        option = None
        if getattr(document, "update_time", None) is not None:
            option = client.write_option(last_update_time=document.update_time)
        batch.delete(document.reference, option=option)
        batch_count += 1
        if batch_count == 400:
            batch.commit()
            batch = client.batch()
            batch_count = 0

    for document in collection.stream():
        data = document.to_dict() or {}
        created = data.get("created_at")
        expiry = data.get("history_expires_at")
        pin_expiry = data.get("pin_expires_at")
        if isinstance(created, datetime) and created.tzinfo is None:
            created = created.replace(tzinfo=timezone.utc)
        if isinstance(expiry, datetime) and expiry.tzinfo is None:
            expiry = expiry.replace(tzinfo=timezone.utc)
        if isinstance(pin_expiry, datetime) and pin_expiry.tzinfo is None:
            pin_expiry = pin_expiry.replace(tzinfo=timezone.utc)
        active_pin = data.get("pinned") is True and isinstance(pin_expiry, datetime) and pin_expiry > current
        live_history = isinstance(expiry, datetime) and expiry > current
        if not active_pin and not live_history:
            delete(document)
            continue
        created = created if isinstance(created, datetime) else datetime.min.replace(tzinfo=timezone.utc)
        ranked.append((active_pin, created, document))
        ranked.sort(key=lambda entry: (entry[0], entry[1]), reverse=True)
        if len(ranked) > 100:
            _pinned, _created, excess = ranked.pop()
            delete(excess)
    if batch_count:
        batch.commit()


def _write_broadcast_history(client, item):
    """Idempotently persist one accepted notification and prune its app history."""
    app_id = item["app_id"]
    feed = item["feed"]
    ref = (client.collection("notification_history").document(app_id)
           .collection("items").document(item["id"]))
    accepted_at = parse_time(item.get("accepted_at"))
    if accepted_at == datetime.min.replace(tzinfo=timezone.utc):
        accepted_at = now()
    payload = notification_history_document(
        item["title"], item["body"], feed, created_at=accepted_at,
    )
    try:
        # A retry must not reset fields that an admin may have changed after
        # the first successful write (especially a pin and its expiry).
        ref.create(payload)
    except AlreadyExists:
        pass
    try:
        prune_notification_history(client, app_id)
    except Exception as error:
        log_operation_error("prune broadcast notification history", error, app=app_id)


def notification_history_client(key_path, database=FIRESTORE_DATABASE):
    """Build one reusable client from the Admin key already used by Checker."""
    certificate = credentials.Certificate(str(key_path))
    return Client(
        project=certificate.project_id,
        credentials=certificate.get_credential(),
        database=database,
    )


class NotificationHistoryOutbox:
    """Persist accepted push history locally and write it off the polling thread."""

    RETRY_SECONDS = 5
    MAX_RETRY_SECONDS = 300
    SWEEP_SECONDS = 3600

    def __init__(self, client, path, stop):
        self.client = client
        self.path = Path(path)
        self.stop = stop
        self.lock = threading.RLock()
        self.wake = threading.Event()
        self.load_failed = False
        self.pending = self._load()
        self.thread = threading.Thread(
            target=self._run, name="notification-history", daemon=True,
        )

    def _load(self):
        try:
            data = json.loads(self.path.read_text(encoding="utf-8"))
            if isinstance(data, list) and all(
                isinstance(row, dict) and isinstance(row.get("id"), str)
                and row.get("feed") in HISTORY_APPS
                and isinstance(row.get("title"), str)
                and isinstance(row.get("body"), str)
                for row in data
            ):
                return data
            self.load_failed = True
            logging.error("Notification-history outbox has an invalid shape; preserving the file")
        except FileNotFoundError:
            return []
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
            self.load_failed = True
            log_operation_error("read notification-history outbox", error)
        return []

    def _save_locked(self):
        self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        temp = self.path.with_suffix(self.path.suffix + ".tmp")
        temp.write_text(json.dumps(self.pending, separators=(",", ":")), encoding="utf-8")
        try:
            temp.chmod(0o600)
        except OSError:
            pass
        temp.replace(self.path)

    def start(self):
        if not self.thread.is_alive():
            self.thread.start()
        if self.pending:
            self.wake.set()

    def enqueue(self, title, body, feed):
        if feed not in HISTORY_APPS:
            raise ValueError(f"Unknown notification history feed: {feed}")
        if self.load_failed:
            log_operation_error(
                "queue accepted notification history",
                RuntimeError("existing outbox could not be read"), feed=feed,
            )
            return False
        row = {
            "id": uuid4().hex,
            "app_id": HISTORY_APPS[feed],
            "feed": feed,
            "title": title,
            "body": body,
            "accepted_at": now().isoformat(),
        }
        try:
            with self.lock:
                self.pending.append(row)
                self._save_locked()
        except Exception as error:
            with self.lock:
                if self.pending and self.pending[-1] is row:
                    self.pending.pop()
            log_operation_error("queue accepted notification history", error, feed=feed)
            return False
        self.wake.set()
        return row["id"]

    def _finish(self, item_id):
        with self.lock:
            old = self.pending
            self.pending = [row for row in old if row["id"] != item_id]
            try:
                self._save_locked()
            except Exception:
                self.pending = old
                raise

    def _sweep(self):
        for app_id in set(HISTORY_APPS.values()):
            try:
                prune_notification_history(self.client, app_id)
            except Exception as error:
                log_operation_error("hourly notification-history cleanup", error, app=app_id)

    def _run(self):
        next_sweep = time.monotonic() + self.SWEEP_SECONDS
        failures = 0
        while True:
            with self.lock:
                item = self.pending[0] if self.pending else None
            if self.stop.is_set() and item is None:
                return
            if item is not None:
                try:
                    audit_event("history_write_attempt", history_id=item["id"], app=item["app_id"])
                    _write_broadcast_history(self.client, item)
                    self._finish(item["id"])
                    audit_event("history_write_completed", history_id=item["id"], app=item["app_id"])
                    failures = 0
                    continue
                except Exception as error:
                    failures += 1
                    delay = min(self.MAX_RETRY_SECONDS,
                                self.RETRY_SECONDS * (2 ** min(failures - 1, 6)))
                    log_operation_error(
                        "persist broadcast notification history", error,
                        app=item.get("app_id"), feed=item.get("feed"),
                        retry_in_seconds=delay,
                    )
                    self.wake.wait(delay)
                    self.wake.clear()
                    continue
            if time.monotonic() >= next_sweep:
                self._sweep()
                next_sweep = time.monotonic() + self.SWEEP_SECONDS
            timeout = max(1, min(60, next_sweep - time.monotonic()))
            self.wake.wait(timeout)
            self.wake.clear()


_history_outbox_lock = threading.Lock()
_history_outbox = None


def configure_notification_history(client, path=None, stop=None):
    """Start the durable writer with the runtime's configured Firestore client."""
    global _history_outbox
    with _history_outbox_lock:
        runtime = Path(path) if path is not None else RUNTIME / "notification-history-outbox.json"
        stop = stop or threading.Event()
        if _history_outbox is not None and _history_outbox.path == runtime:
            _history_outbox.client = client
            _history_outbox.stop = stop
        else:
            _history_outbox = NotificationHistoryOutbox(client, runtime, stop)
        _history_outbox.start()
        _history_outbox.wake.set()
        return _history_outbox


def record_broadcast_history(title, body, feed):
    """Queue history after FCM acceptance without delaying feed polling."""
    with _history_outbox_lock:
        outbox = _history_outbox
    if outbox is None:
        log_operation_error(
            "queue accepted notification history",
            RuntimeError("history writer is not configured"), feed=feed,
        )
        return False
    return outbox.enqueue(title, body, feed)


def send_push(topic, title, body, data, feed=None, *, attempt_id=None):
    """Correlate the decision, FCM response and durable history without logging credentials."""
    attempt_id = attempt_id or uuid4().hex
    reason = {
        "test": "manual_tray_test",
        "notice_update": "notice_page_one_changed",
        "placement_result_update": "company_index_changed",
    }.get(data.get("type"), "unknown")
    audit_event("push_attempt", attempt_id=attempt_id, reason=reason, topic=topic,
                feed=feed, count=data.get("count"), title=title, body=body)
    try:
        message_id = _submit_push(topic, title, body, data)
    except Exception as error:
        audit_event("push_failed", attempt_id=attempt_id, error_type=type(error).__name__)
        log_operation_error("send FCM feed notification", error, topic=topic,
                            data_type=data.get("type"))
        raise
    history_id = None
    if feed is not None:
        try:
            history_id = record_broadcast_history(title, body, feed)
        except Exception as error:
            # A local history failure must never trigger a second FCM send.
            log_operation_error("queue accepted notification history", error, feed=feed)
    audit_event("push_accepted", attempt_id=attempt_id, message_id=message_id,
                history_id=history_id or None,
                history="skipped" if feed is None else "queued" if history_id else "queue_failed")
    return message_id


def _submit_push(topic, title, body, data):
    try:
        firebase_admin.get_app()
    except ValueError:
        raw = os.environ["FCM_SERVICE_ACCOUNT_JSON"]
        firebase_admin.initialize_app(credentials.Certificate(json.loads(raw)))
    message = messaging.Message(
        notification=messaging.Notification(title=title, body=body),
        data={k: str(v) for k, v in data.items()},
        topic=topic,
        android=messaging.AndroidConfig(
            priority="high",
            notification=messaging.AndroidNotification(
                channel_id="noticeboard_alerts" if topic == NOTICE_TOPIC else "placement_v2_alerts"
            ),
        ),
    )
    return messaging.send(message)


def season_year():
    current = now()
    return current.year if current.month >= 7 else current.year - 1


def feeds():
    return {
        "internship_company": {
            "url": f"https://results.channeli.in/{season_year()}/internship/company/index.json",
            "topic": INTERNSHIP_TOPIC, "kind": "result", "season": "internship", "view": "company",
        },
        "notices": {
            "url": "https://channeli.in/api/noticeboard/new/?page=1",
            "topic": NOTICE_TOPIC, "kind": "notice",
        },
        "placement_company": {
            "url": f"https://results.channeli.in/{season_year()}/placement/company/index.json",
            "topic": PLACEMENT_TOPIC, "kind": "result", "season": "placement", "view": "company",
        },
    }


def notices_diff(old, payload):
    if not isinstance(payload, dict) or not isinstance(payload.get("results"), list):
        raise ValueError("Expected noticeboard response with a results array")
    new, changes = {}, []
    for item in payload.get("results", []):
        key = str(item.get("id", ""))
        if not key:
            continue
        digest = hashlib.sha256(json.dumps(item, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()
        new[key] = {"hash": digest}
        previous = old.get(key)
        if previous is None or previous.get("hash") != digest:
            changes.append(item)
    return new, changes


def _notice_log_value(value, limit):
    """Keep notice metadata bounded and safe for a single structured log line."""
    if value is None or isinstance(value, bool):
        return None
    if not isinstance(value, (str, int)):
        return None
    return str(value).replace("\r", " ").replace("\n", " ")[:limit]


def log_notice_changes(changes, old_records, attempt_id=None):
    """Log minimal attribution metadata for each newly detected notice change."""
    for item in changes:
        notice_id = _notice_log_value(item.get("id"), 64)
        if not notice_id:
            continue
        uploader = item.get("uploader")
        uploader = uploader if isinstance(uploader, dict) else {}
        banner = item.get("banner")
        banner = banner if isinstance(banner, dict) else {}
        event = {
            "attempt_id": attempt_id,
            "change": "updated" if notice_id in old_records else "new",
            "notice_id": notice_id,
            "title": _notice_log_value(item.get("title"), 200),
            "datetime_created": _notice_log_value(item.get("datetimeCreated"), 64),
            "datetime_modified": _notice_log_value(item.get("datetimeModified"), 64),
            "uploader_id": _notice_log_value(uploader.get("id"), 64),
            "uploader_name": _notice_log_value(uploader.get("fullName"), 120),
            "banner_id": _notice_log_value(banner.get("id"), 64),
            "banner_name": _notice_log_value(banner.get("name"), 200),
            "is_draft": item.get("isDraft") if isinstance(item.get("isDraft"), bool) else None,
            "is_edited": item.get("isEdited") if isinstance(item.get("isEdited"), bool) else None,
        }
        audit_event("notice_change_detected", **event)


def result_diff(old, payload, view):
    if not isinstance(payload, list):
        raise ValueError("Expected results index to be a JSON array")
    new, changes = {}, []
    for item in payload:
        if view == "company":
            key = str(item.get("companyId") or item.get("companyName") or item.get("detail") or "")
        else:
            key = "|".join(str(item.get(k) or "") for k in ("studentBranchCode", "studentDegree", "studentBranchName"))
        if not key:
            continue
        digest = hashlib.sha256(json.dumps(item, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        label = str((item.get("companyName") or item.get("detail") or "Company")
                    if view == "company" else
                    (item.get("studentBranchName") or item.get("studentDegree") or "Branch"))
        new[key] = {"hash": digest, "label": label}
        previous = old.get(key)
        if previous is None or previous.get("hash") != digest:
            changes.append({"kind": "new" if previous is None else "updated", "label": label})
    removed = [{"kind": "removed", "label": str(old[key].get("label") or "")}
               for key in old.keys() - new.keys()]
    return new, changes, removed


def change_notification_body(feed_label, changes, removed, *, budget=1500):
    """Describe all observed changes without exceeding the topic FCM payload budget."""
    events = list(changes) + list(removed)
    counts = {kind: sum(item["kind"] == kind for item in events)
              for kind in ("new", "updated", "removed")}
    summary = ", ".join(f"{count} {kind}" for kind, count in counts.items() if count)
    labels = []
    for item in events:
        label = item.get("label", "").strip()
        if label:
            labels.append(f"{item['kind'].title()}: {label}")
    prefix = f"{feed_label}: {len(events)} changes ({summary})."
    if counts["removed"] and len([item for item in removed if not item.get("label")]):
        prefix += " Some removed item names are unavailable from the previous cache."
    if not labels:
        return prefix
    body = prefix + " "
    shown = []
    for label in labels:
        candidate = body + ("; " if shown else "") + label
        if len(candidate.encode("utf-8")) > budget:
            break
        body = candidate
        shown.append(label)
    remainder = len(labels) - len(shown)
    if remainder:
        suffix = f"; and {remainder} more"
        while shown and len((body + suffix).encode("utf-8")) > budget:
            body = body[:body.rfind("; ")] if "; " in body else prefix
            shown.pop()
            remainder += 1
            suffix = f"; and {remainder} more"
        if len((body + suffix).encode("utf-8")) <= budget:
            body += suffix
    return body


def retry_delay(response, count):
    header = response.headers.get("Retry-After")
    if header:
        try:
            return min(MAX_BACKOFF, max(5, int(header)))
        except ValueError:
            try:
                return min(MAX_BACKOFF, max(5, int((parsedate_to_datetime(header) - now()).total_seconds())))
            except (TypeError, ValueError):
                pass
    return min(MAX_BACKOFF, 5 * (2 ** min(count, 6)))


def seconds_until_next_poll(blob, *, baseline_feeds=()):
    """Return the time until the next enabled feed is due.

    Feed deadlines are based on each feed's last completed check rather than a
    shared, start-anchored sweep timer. This avoids making a feed wait another
    full sweep when its deadline falls just after its previous check in a cycle.
    """
    current = now()
    saved_feeds = load_state(blob).get("feeds", {})
    baseline_feeds = set(baseline_feeds or ())
    deadlines = []

    for name, feed in feeds().items():
        if not enabled(name):
            audit_event("feed_skipped", feed=name, reason="disabled")
            continue
        saved = saved_feeds.get(name, {})
        retry_value = saved.get("retry_until")
        retry_until = parse_time(saved.get("retry_until"))
        retry_pending = (isinstance(retry_value, str)
                         and retry_until > datetime.min.replace(tzinfo=timezone.utc))
        if retry_pending:
            if retry_until > current:
                deadlines.append(retry_until)
            else:
                return 0.0
            continue
        if (name in baseline_feeds
                or saved.get("url") != feed["url"]
                or not saved.get("checked_at")
                or "records" not in saved):
            return 0.0
        last_success = parse_time(saved.get("checked_at"))
        deadlines.append(last_success + timedelta(seconds=feed_interval(name)))

    if not deadlines:
        return float(settings().get("interval", 5))
    return max(0.0, (min(deadlines) - current).total_seconds())


def wait_for_next_poll(blob, stop_event, *, baseline_feeds=()):
    """Wait until a feed is due while checking settings and stop state promptly."""
    while not stop_event.is_set():
        delay = seconds_until_next_poll(blob, baseline_feeds=baseline_feeds)
        if delay <= 0:
            return True
        if stop_event.wait(min(1.0, delay)):
            return False
    return False


def poll_feeds(blob, *, baseline_feeds=()):
    state = load_state(blob)
    active_feeds = feeds()
    baseline_feeds = set(baseline_feeds or ())
    baselined = set()
    state["feeds"] = {
        name: saved for name, saved in state["feeds"].items() if name in active_feeds
    }
    first_run = not state["feeds"]

    for name, feed in active_feeds.items():
        if not enabled(name):
            continue
        force_baseline = name in baseline_feeds
        saved = state["feeds"].get(name, {})
        url_changed = saved.get("url") not in (None, feed["url"])
        started = time.monotonic()
        push_pending = False
        current_time = now()
        retry_value = saved.get("retry_until")
        retry_until = parse_time(retry_value)
        retry_pending = isinstance(retry_value, str) and retry_until > datetime.min.replace(tzinfo=timezone.utc)
        if retry_until > current_time:
            audit_event("feed_skipped", feed=name, reason="retry_backoff",
                        retry_until=retry_until.isoformat())
            continue
        if not force_baseline and not url_changed and not retry_pending:
            last_success = parse_time(saved.get("checked_at"))
            if (saved.get("checked_at") and
                    current_time < last_success + timedelta(seconds=feed_interval(name))):
                audit_event("feed_skipped", feed=name, reason="interval_not_due")
                continue
        headers = {"User-Agent": "ChanneliNoticeResultChecker/1.0"}
        if saved.get("etag") and not url_changed and not force_baseline:
            headers["If-None-Match"] = saved["etag"]
        try:
            metric(name, "poll_attempts")
            audit_event("feed_request_started", feed=name, url=feed["url"],
                        conditional="If-None-Match" in headers, baseline=force_baseline)
            response = requests.get(feed["url"], headers=headers, timeout=REQUEST_TIMEOUT)
            elapsed = time.monotonic() - started
            metric(name, "request_seconds", elapsed, last_request_ms=round(elapsed * 1000))
            logging.info("Feed %s HTTP %s in %.2fs", name, response.status_code, elapsed)
            audit_event("feed_response_received", feed=name, status=response.status_code,
                        elapsed_ms=round(elapsed * 1000))
            if response.status_code == 304:
                if force_baseline:
                    raise ValueError("Received 304 while refreshing a startup baseline")
                if url_changed or "records" not in saved:
                    raise ValueError("Received 304 without a snapshot for the requested feed URL")
                metric(name, "poll_successes", last_success=now().isoformat())
                saved["checked_at"] = now().isoformat()
                saved["retry_count"] = 0
                saved.pop("retry_until", None)
                state["feeds"][name] = saved
                continue
            if response.status_code == 429 or response.status_code >= 500:
                count = int(saved.get("retry_count", 0)) + 1
                saved["retry_count"] = count
                delay = max(retry_delay(response, count), feed_interval(name))
                saved["retry_until"] = (now() + timedelta(seconds=delay)).isoformat()
                state["feeds"][name] = saved
                metric(name, "poll_failures", last_failure=now().isoformat())
                logging.warning("Feed %s returned HTTP %s; retrying after %ss",
                                name, response.status_code, delay)
                continue
            response.raise_for_status()
            payload = response.json()
            metric(name, "poll_successes", last_success=now().isoformat())
            old = {} if force_baseline or url_changed else saved.get("records", {})
            last_push = saved.get("last_push_accepted")
            quiet_baseline = force_baseline or first_run or url_changed or "records" not in saved
            if feed["kind"] == "notice":
                # Preserve the existing page-one notice behavior and wording.
                records, changes = notices_diff(old, payload)
                audit_event("feed_comparison", feed=name, records=len(records),
                            changed=len(changes), baseline=quiet_baseline)
                if changes and not quiet_baseline:
                    attempt_id = uuid4().hex
                    log_notice_changes(changes, old, attempt_id)
                    titles = [str(item.get("title") or "Notice") for item in changes[:3]]
                    body = titles[0] if len(changes) == 1 else f"{len(changes)} new/updated notices: " + "; ".join(titles)
                    metric(name, "changes_detected", len(changes))
                    metric(name, "push_attempts")
                    push_pending = True
                    send_push(feed["topic"], "Noticeboard update", body[:500],
                              {"type": "notice_update", "count": len(changes)}, feed=name,
                              attempt_id=attempt_id)
                    metric(name, "pushes_accepted")
                    push_pending = False
                    last_push = now().isoformat()
            else:
                records, changes, removed = result_diff(old, payload, feed["view"])
                total_changes = len(changes) + len(removed)
                audit_event("feed_comparison", feed=name, records=len(records),
                            changed=len(changes), removed=len(removed), baseline=quiet_baseline,
                            changes=changes, removals=removed)
                if total_changes and not quiet_baseline:
                    label = f"{feed['season'].title()} {feed['view']} results"
                    body = change_notification_body(label, changes, removed)
                    metric(name, "changes_detected", total_changes)
                    metric(name, "push_attempts")
                    push_pending = True
                    send_push(feed["topic"], f"{feed['season'].title()} results updated", body,
                              {"type": "placement_result_update", "feed": name, "count": total_changes}, feed=name)
                    metric(name, "pushes_accepted")
                    push_pending = False
                    last_push = now().isoformat()
            if quiet_baseline:
                logging.info(
                    "Feed %s established a quiet %s baseline with %s records",
                    name, "startup" if force_baseline else "initial", len(records),
                )
            if force_baseline:
                baselined.add(name)
            state["feeds"][name] = {
                "records": records, "etag": response.headers.get("ETag"), "url": feed["url"],
                "retry_count": 0, "checked_at": now().isoformat(),
                "last_push_accepted": last_push,
            }
        except requests.RequestException as error:
            metric(name, "poll_failures", last_failure=now().isoformat())
            count = int(saved.get("retry_count", 0)) + 1
            delay = max(feed_interval(name), min(MAX_BACKOFF, 5 * (2 ** min(count, 6))))
            saved["retry_count"] = count
            saved["retry_until"] = (now() + timedelta(seconds=delay)).isoformat()
            state["feeds"][name] = saved
            log_operation_error("request or send feed update", error,
                                feed=name, retry_in_seconds=delay)
        except Exception as error:
            if push_pending: metric(name, "push_failures")
            metric(name, "processing_failures", last_failure=now().isoformat())
            failures = int(saved.get("retry_count", 0)) + 1
            delay = max(feed_interval(name), min(MAX_BACKOFF, 5 * (2 ** min(failures, 6))))
            saved["retry_count"] = failures
            saved["retry_until"] = (now() + timedelta(seconds=delay)).isoformat()
            state["feeds"][name] = saved
            log_operation_error("process feed response", error, feed=name,
                                retry_in_seconds=delay)

    blob.upload_blob(json.dumps(state, separators=(",", ":")), overwrite=True)
    audit_event("feed_snapshot_saved", feeds=sorted(state["feeds"]))
    return baselined

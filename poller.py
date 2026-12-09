import time
from runtime_control import enabled, feed_interval, metric, settings

import hashlib
import json
import logging
import os
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime

import firebase_admin
import requests
from firebase_admin import credentials, messaging

NOTICE_TOPIC = "noticeboard_v2_alerts"
PLACEMENT_TOPIC = "placement_v2_alerts"
INTERNSHIP_TOPIC = "placement_v2_internship_alerts"
REQUEST_TIMEOUT = 10
MAX_BACKOFF = 30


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
        logging.warning("Snapshot is unreadable; starting a new baseline (%s)",
                        type(error).__name__)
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


def send_push(topic, title, body, data):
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
    messaging.send(message)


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
        new[key] = {"hash": digest}
        previous = old.get(key)
        if previous is None or previous.get("hash") != digest:
            changes.append(item)
    return new, changes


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
            continue
        if not force_baseline and not url_changed and not retry_pending:
            last_success = parse_time(saved.get("checked_at"))
            if (saved.get("checked_at") and
                    current_time < last_success + timedelta(seconds=feed_interval(name))):
                continue
        headers = {"User-Agent": "ChanneliNoticeResultChecker/1.0"}
        if saved.get("etag") and not url_changed and not force_baseline:
            headers["If-None-Match"] = saved["etag"]
        try:
            metric(name, "poll_attempts")
            response = requests.get(feed["url"], headers=headers, timeout=REQUEST_TIMEOUT)
            elapsed = time.monotonic() - started
            metric(name, "request_seconds", elapsed, last_request_ms=round(elapsed * 1000))
            logging.info("Feed %s HTTP %s in %.2fs", name, response.status_code, elapsed)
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
                logging.warning("%s returned %s; backing off", name, response.status_code)
                continue
            response.raise_for_status()
            payload = response.json()
            metric(name, "poll_successes", last_success=now().isoformat())
            old = {} if force_baseline or url_changed else saved.get("records", {})
            last_push = saved.get("last_push_accepted")
            quiet_baseline = force_baseline or first_run or url_changed or "records" not in saved
            if feed["kind"] == "notice":
                records, changes = notices_diff(old, payload)
                if changes and not quiet_baseline:
                    titles = [str(x.get("title") or "Notice") for x in changes[:3]]
                    body = titles[0] if len(changes) == 1 else f"{len(changes)} new/updated notices: " + "; ".join(titles)
                    metric(name, "changes_detected", len(changes))
                    metric(name, "push_attempts")
                    push_pending = True
                    send_push(feed["topic"], "Noticeboard update", body[:500],
                              {"type": "notice_update", "count": len(changes)})
                    metric(name, "pushes_accepted")
                    push_pending = False
                    last_push = now().isoformat()
            else:
                records, changes = result_diff(old, payload, feed["view"])
                if changes and not quiet_baseline:
                    if feed["view"] == "company":
                        labels = [str(x.get("companyName") or "Company") for x in changes[:3]]
                    else:
                        labels = [str(x.get("studentBranchName") or x.get("studentDegree") or "Branch") for x in changes[:3]]
                    body = f"{feed['season'].title()} {feed['view']} results changed: " + ", ".join(labels)
                    metric(name, "changes_detected", len(changes))
                    metric(name, "push_attempts")
                    push_pending = True
                    send_push(feed["topic"], f"{feed['season'].title()} results updated", body[:500],
                              {"type": "placement_result_update", "feed": name, "count": len(changes)})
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
            logging.warning("%s failed; backing off %ss: %s", name, delay, error)
        except Exception:
            if push_pending: metric(name, "push_failures")
            metric(name, "processing_failures", last_failure=now().isoformat())
            failures = int(saved.get("retry_count", 0)) + 1
            delay = max(feed_interval(name), min(MAX_BACKOFF, 5 * (2 ** min(failures, 6))))
            saved["retry_count"] = failures
            saved["retry_until"] = (now() + timedelta(seconds=delay)).isoformat()
            state["feeds"][name] = saved
            logging.exception("Could not process feed %s; backing off %ss and retaining prior snapshot", name, delay)

    blob.upload_blob(json.dumps(state, separators=(",", ":")), overwrite=True)
    return baselined

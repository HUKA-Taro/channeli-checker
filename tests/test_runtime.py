import importlib.util
import base64
import io
import json
import logging
import os
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
import sys
import types
from datetime import datetime, timedelta, timezone
from email.message import Message
from urllib.error import HTTPError
import zipfile
from types import SimpleNamespace
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import app_versions
import checker_status
import runtime_control as control
import poller
import run_local as local
from run_local import Snapshot
import runtime_supervisor as supervisor


class NeverStop:
    def is_set(self):
        return False
    def wait(self, seconds):
        return False


class StopAfterWaits:
    def __init__(self, count):
        self.count = count
        self.waits = 0
    def is_set(self):
        return self.waits >= self.count
    def wait(self, seconds):
        self.waits += 1
        return self.is_set()


class FakeMailboxSnapshot:
    def __init__(self, ref):
        self.data = dict(ref.data)
        self.read_time = ref.read_time
        self.update_time = ref.update_time
    def to_dict(self):
        return dict(self.data)


class FakeChunkDocument:
    def __init__(self):
        self.data = {}
    def set(self, data, **kwargs):
        self.data.update(data)


class FakeChunkCollection:
    def __init__(self):
        self.documents = {}
    def document(self, name):
        return self.documents.setdefault(name, FakeChunkDocument())


class FakeMailboxRef:
    def __init__(self, data=None):
        self.data = data or {"state": "idle"}
        self.read_time = datetime.now(timezone.utc)
        self.update_time = self.read_time
        self.chunks = FakeChunkCollection()
    def get(self, **kwargs):
        return FakeMailboxSnapshot(self)
    def update(self, fields, **kwargs):
        self.data.update(fields)
        self.update_time = datetime.now(timezone.utc)
        return types.SimpleNamespace(update_time=self.update_time)
    def collection(self, name):
        assert name == "chunks"
        return self.chunks


class FakeMailboxClient:
    def write_option(self, **kwargs):
        return kwargs


def load_bootstrap():
    fake_fcntl = types.SimpleNamespace(LOCK_EX=1, LOCK_NB=2, flock=lambda *_: None)
    with patch.dict(sys.modules, {"fcntl": fake_fcntl}):
        spec = importlib.util.spec_from_file_location(
            "test_bootstrap", Path(__file__).resolve().parents[1] / "run_homelab.py"
        )
        bootstrap = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(bootstrap)
    return bootstrap


def load_bootstrap_updater():
    fake_fcntl = types.SimpleNamespace()
    with patch.dict(sys.modules, {"fcntl": fake_fcntl}):
        spec = importlib.util.spec_from_file_location(
            "test_bootstrap_updater",
            Path(__file__).resolve().parents[1] / "bootstrap_updater.py",
        )
        updater = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(updater)
    return updater

class RuntimeTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.patch = patch.object(control, "RUNTIME", self.root)
        self.patch.start()
        poller_schedule = patch.object(poller, "feed_interval", return_value=0)
        poller_schedule.start()
        self.addCleanup(poller_schedule.stop)
    def tearDown(self):
        audit = logging.getLogger("checker.audit")
        for handler in tuple(audit.handlers):
            audit.removeHandler(handler)
            handler.flush()
            handler.close()
        self.patch.stop()
        self.temp.cleanup()
    def test_settings_survive_reload_and_default_all_on(self):
        self.assertTrue(control.enabled("internship_company"))
        control.write_json("settings.json", {"interval": 12, "feeds": {"notices": False}})
        self.assertEqual(control.interval(), 12)
        self.assertFalse(control.enabled("notices"))
        self.assertTrue(control.enabled("placement_company"))
        self.assertEqual(json.loads((self.root / "settings.json").read_text())["interval"], 12)

    def test_polling_interval_caps_legacy_values_at_thirty_minutes(self):
        for saved, expected in ((1800, 1800), (1801, 1800), (3600, 1800), (300, 300), (True, 5), (0, 5)):
            with self.subTest(saved=saved):
                control.write_json("settings.json", {"interval": saved})
                self.assertEqual(control.interval(), expected)

    def test_feed_interval_overrides_and_scheduler_use_active_feed_rates(self):
        control.write_json("settings.json", {
            "interval": 60,
            "feeds": {},
            "feed_intervals": {"notices": 300, "placement_company": 30,
                               "internship_company": 1800, "unknown": 1,
                               "bad": True},
        })
        self.assertEqual(control.feed_interval("notices"), 300)
        self.assertEqual(control.feed_interval("placement_company"), 30)
        self.assertEqual(control.feed_interval("internship_company"), 1800)
        self.assertEqual(control.scheduler_interval(), 30)
        self.assertEqual(control.max_feed_interval(), 1800)
        control.write_settings({
            "interval": 60, "feeds": {"notices": False, "placement_company": False},
            "feed_intervals": {"notices": 300, "placement_company": 30},
        })
        self.assertEqual(control.scheduler_interval(), 60)
        self.assertEqual(control.max_feed_interval(), 60)

    def test_single_feed_override_falls_back_to_shared_default_when_cleared(self):
        control.write_json("settings.json", {
            "interval": 15, "feeds": {}, "feed_intervals": {"notices": 300},
        })
        self.assertEqual(control.feed_interval("notices"), 300)
        self.assertEqual(control.feed_interval("placement_company"), 15)

    def test_supervisor_cadences_are_bounded_and_timed_modules_restore(self):
        now = time.time()
        config = control.normalize_service_config({
            "cadences": {
                "power_mailbox": 15, "mailboxes": 3600, "heartbeat": 900,
                "app_versions": 86400, "checker_updates": 300,
            },
            "modules": {"heartbeat": False},
            "module_resume_at": {"heartbeat": now + 432000},
        }, now=now)
        self.assertEqual(config["cadences"], {
            "power_mailbox": 15, "mailboxes": 3600, "heartbeat": 900,
            "app_versions": 86400, "checker_updates": 300,
        })
        self.assertFalse(config["modules"]["heartbeat"])
        self.assertIn("heartbeat", config["module_resume_at"])

        expired = control.normalize_service_config({
            **config, "module_resume_at": {"heartbeat": now - 1},
        }, now=now)
        self.assertTrue(expired["modules"]["heartbeat"])
        self.assertNotIn("heartbeat", expired["module_resume_at"])
        bounded = control.normalize_service_config({
            "cadences": {"power_mailbox": 14, "checker_updates": 86401},
        }, now=now)
        self.assertEqual(bounded["cadences"]["power_mailbox"], 60)
        self.assertEqual(bounded["cadences"]["checker_updates"], 3600)

    def test_local_service_reads_wait_for_supervisor_before_expiring_module_timer(self):
        now = time.time()
        control.write_json("service-config.json", {
            "modules": {"heartbeat": False},
            "module_resume_at": {"heartbeat": now - 1},
        })
        config = control.service_config()
        self.assertFalse(config["modules"]["heartbeat"])
        self.assertIn("heartbeat", config["module_resume_at"])

        refreshed = control.normalize_service_config({
            "modules": {"heartbeat": False},
            "module_resume_at": {"heartbeat": now + 3600},
        }, now=now)
        control.write_service_config(refreshed)
        config = control.service_config()
        self.assertFalse(config["modules"]["heartbeat"])
        self.assertGreater(config["module_resume_at"]["heartbeat"], now)

    def test_malformed_and_overlong_module_timers_are_discarded_safely(self):
        now = time.time()
        saved = control.normalize_service_config({
            "modules": {"heartbeat": False, "app_versions": False},
            "module_resume_at": {
                "heartbeat": float("nan"),
                "app_versions": now + control.MAX_TIMED_MODULE_SECONDS + 1,
            },
        }, now=now)
        self.assertFalse(saved["modules"]["heartbeat"])
        self.assertFalse(saved["modules"]["app_versions"])
        self.assertEqual(saved["module_resume_at"], {})

    def test_service_config_persists_without_changing_feed_settings(self):
        control.write_json("settings.json", {
            "interval": 5, "feeds": {"notices": False},
            "feed_intervals": {"placement_company": 60},
        })
        control.write_service_config({
            "cadences": {"heartbeat": 60},
            "modules": {"heartbeat": False},
        })
        self.assertFalse(control.service_config()["modules"]["heartbeat"])
        self.assertFalse(control.enabled("notices"))
        self.assertEqual(control.feed_interval("placement_company"), 60)

    def test_feed_interval_sidecar_survives_legacy_settings_rewrite(self):
        control.write_json("settings.json", {
            "interval": 5, "feeds": {"notices": True},
            "feed_intervals": {"placement_company": 60},
        })
        migrated = control.settings()
        self.assertEqual(migrated["feed_intervals"], {"placement_company": 60})
        self.assertTrue((self.root / control.FEED_INTERVAL_SIDECAR).is_file())
        self.assertEqual(control.settings()["interval"], 5)
        legacy_mirror = control.read_json("settings.json")
        self.assertEqual(legacy_mirror["interval"], 60)
        self.assertTrue(legacy_mirror["feed_intervals_sidecar"])

        # v1.1.11 rewrites the shared settings file without knowing feed_intervals.
        control.write_json("settings.json", {
            "interval": 15, "feeds": {"notices": False},
        })
        restored = control.settings()
        self.assertEqual(restored["interval"], 15)
        self.assertFalse(restored["feeds"]["notices"])
        self.assertEqual(restored["feed_intervals"], {"placement_company": 60})
        self.assertTrue(control.read_json("settings.json")["feed_intervals_sidecar"])

        control.write_json("settings.json", {"interval": 5, "feeds": {}})
        reset_by_old_client = control.settings()
        self.assertEqual(reset_by_old_client["interval"], 5)
        self.assertEqual(reset_by_old_client["feed_intervals"], {"placement_company": 60})

    def test_feed_intervals_change_request_schedule_without_changing_other_feeds(self):
        current = datetime(2026, 12, 7, tzinfo=timezone.utc)
        definitions = poller.feeds()
        saved = {name: {
            "url": feed["url"],
            "checked_at": (current - timedelta(seconds=age)).isoformat(),
            "records": {"saved": {"hash": "old"}},
        } for name, feed, age in (
            ("notices", definitions["notices"], 60),
            ("placement_company", definitions["placement_company"], 40),
            ("internship_company", definitions["internship_company"], 61),
        )}
        control.write_json("settings.json", {
            "interval": 5, "feeds": {},
            "feed_intervals": {"notices": 300, "placement_company": 30,
                               "internship_company": 60},
        })
        blob = Snapshot()
        blob.upload_blob(json.dumps({"feeds": saved}), overwrite=True)
        requested = []
        with patch.object(poller, "now", return_value=current), \
                patch.object(poller, "requests") as requests, \
                patch.object(poller, "send_push"):
            with patch.object(poller, "feed_interval", side_effect=control.feed_interval):
                requests.get.side_effect = lambda url, **kwargs: (
                    requested.append(url) or SimpleNamespace(
                        status_code=304, headers={}, raise_for_status=lambda: None,
                        json=lambda: None,
                    )
                )
                poller.poll_feeds(blob)
        self.assertCountEqual(requested, [definitions["placement_company"]["url"],
                                         definitions["internship_company"]["url"]])

    def test_next_poll_delay_uses_each_feeds_own_due_time(self):
        current = datetime(2026, 12, 9, tzinfo=timezone.utc)
        definitions = poller.feeds()
        saved = {
            "notices": {
                "url": definitions["notices"]["url"],
                "checked_at": (current - timedelta(seconds=29.8)).isoformat(),
                "records": {},
            },
            "placement_company": {
                "url": definitions["placement_company"]["url"],
                "checked_at": (current - timedelta(seconds=270)).isoformat(),
                "records": {},
            },
            "internship_company": {
                "url": definitions["internship_company"]["url"],
                "checked_at": current.isoformat(),
                "records": {},
            },
        }
        control.write_settings({
            "interval": 5,
            "feeds": {"internship_company": False},
            "feed_intervals": {"notices": 30, "placement_company": 300,
                               "internship_company": 600},
        })
        blob = Snapshot()
        blob.upload_blob(json.dumps({"feeds": saved}), overwrite=True)
        with patch.object(poller, "now", return_value=current), \
                patch.object(poller, "feed_interval", side_effect=control.feed_interval):
            # At a 30-second start-anchored sweep, the notice request would be
            # checked just before its 30-second deadline and wait a full sweep.
            # The due-time scheduler should instead wake when the final 0.2s is up.
            self.assertAlmostEqual(
                poller.seconds_until_next_poll(blob), 0.2, places=2)

            saved["notices"]["checked_at"] = current.isoformat()
            blob.upload_blob(json.dumps({"feeds": saved}), overwrite=True)
            self.assertAlmostEqual(
                poller.seconds_until_next_poll(blob), 30.0, places=2)

    def test_next_poll_delay_respects_retry_and_startup_baselines(self):
        current = datetime(2026, 12, 9, tzinfo=timezone.utc)
        definitions = poller.feeds()
        blob = Snapshot()
        blob.upload_blob(json.dumps({"feeds": {
            "notices": {
                "url": definitions["notices"]["url"],
                "checked_at": (current - timedelta(seconds=600)).isoformat(),
                "retry_until": (current + timedelta(seconds=7)).isoformat(),
                "retry_count": 1,
                "records": {},
            },
        }}), overwrite=True)
        control.write_settings({"interval": 5, "feeds": {"placement_company": False,
                                                            "internship_company": False},
                                "feed_intervals": {"notices": 30}})
        with patch.object(poller, "now", return_value=current), \
                patch.object(poller, "feed_interval", side_effect=control.feed_interval):
            self.assertEqual(poller.seconds_until_next_poll(blob), 7.0)
            self.assertEqual(
                poller.seconds_until_next_poll(blob, baseline_feeds={"notices"}), 7.0)
            blob.upload_blob(json.dumps({"feeds": {}}), overwrite=True)
            self.assertEqual(
                poller.seconds_until_next_poll(blob, baseline_feeds={"notices"}), 0.0)

    def test_expired_retry_deadline_retries_without_waiting_for_regular_interval(self):
        current = datetime(2026, 12, 9, tzinfo=timezone.utc)
        definition = poller.feeds()["notices"]
        blob = Snapshot()
        blob.upload_blob(json.dumps({"feeds": {"notices": {
            "url": definition["url"],
            "checked_at": (current - timedelta(seconds=5)).isoformat(),
            "retry_until": (current - timedelta(seconds=1)).isoformat(),
            "retry_count": 1,
            "records": {"saved": {"hash": "old"}},
        }}}), overwrite=True)
        control.write_settings({"interval": 5, "feeds": {"placement_company": False,
                                                            "internship_company": False},
                                "feed_intervals": {"notices": 300}})
        with patch.object(poller, "now", return_value=current), \
                patch.object(poller, "feed_interval", side_effect=control.feed_interval):
            # poll_feeds treats an expired retry_until as immediately eligible,
            # even though the prior successful check is still within 300s.
            self.assertEqual(poller.seconds_until_next_poll(blob), 0.0)

    def test_next_poll_delay_recalculates_after_feed_interval_change(self):
        current = datetime(2026, 12, 9, tzinfo=timezone.utc)
        definition = poller.feeds()["notices"]
        blob = Snapshot()
        blob.upload_blob(json.dumps({"feeds": {"notices": {
            "url": definition["url"],
            "checked_at": (current - timedelta(seconds=29)).isoformat(),
            "records": {},
        }}}), overwrite=True)
        with patch.object(poller, "now", return_value=current), \
                patch.object(poller, "feed_interval", side_effect=control.feed_interval):
            control.write_settings({"interval": 5, "feeds": {"placement_company": False,
                                                                 "internship_company": False},
                                    "feed_intervals": {"notices": 30}})
            self.assertAlmostEqual(poller.seconds_until_next_poll(blob), 1.0, places=2)
            control.write_settings({"interval": 5, "feeds": {"placement_company": False,
                                                                 "internship_company": False},
                                    "feed_intervals": {"notices": 60}})
            self.assertAlmostEqual(poller.seconds_until_next_poll(blob), 31.0, places=2)

    def test_poll_worker_simulates_default_and_mixed_feed_cadences(self):
        feeds = poller.feeds()
        request_latency = 0.05
        cases = (
            ("all default", 5, {}, set(), 40),
            ("one default", 15,
             {"placement_company": 30, "internship_company": 60}, set(), 180),
            ("two defaults", 10, {"internship_company": 30}, set(), 90),
            ("per-feed 5-10-15", 30,
             {"notices": 5, "placement_company": 10, "internship_company": 15},
             set(), 90),
            ("per-feed 15-30-60", 5,
             {"notices": 15, "placement_company": 30, "internship_company": 60},
             set(), 180),
            ("notices only", 5,
             {"notices": 30, "placement_company": 60, "internship_company": 60},
             {"placement_company", "internship_company"}, 90),
        )

        class VirtualClock:
            def __init__(self):
                self.started = datetime(2026, 12, 9, tzinfo=timezone.utc)
                self.current = self.started

            def now(self):
                return self.current

            def advance(self, seconds):
                self.current += timedelta(seconds=seconds)

            def elapsed(self):
                return (self.current - self.started).total_seconds()

        class VirtualStop:
            def __init__(self, clock, duration):
                self.clock = clock
                self.duration = duration

            def is_set(self):
                return self.clock.elapsed() >= self.duration

            def wait(self, seconds):
                self.clock.advance(seconds)
                return self.is_set()

        for label, default, overrides, disabled, duration in cases:
            with self.subTest(label=label):
                clock = VirtualClock()
                requested_at = {name: [] for name in feeds}
                control.write_settings({
                    "interval": default,
                    "feeds": {name: False for name in disabled},
                    "feed_intervals": overrides,
                })
                names_by_url = {feed["url"]: name for name, feed in feeds.items()}

                def request(url, **_kwargs):
                    name = names_by_url[url]
                    requested_at[name].append(clock.elapsed())
                    clock.advance(request_latency)
                    payload = {"results": []} if name == "notices" else []
                    return SimpleNamespace(
                        status_code=200,
                        headers={},
                        raise_for_status=lambda: None,
                        json=lambda: payload,
                    )

                with patch.object(poller, "now", side_effect=clock.now), \
                        patch.object(poller, "feed_interval",
                                     side_effect=control.feed_interval), \
                        patch.object(poller.requests, "get", side_effect=request):
                    local.poll_worker(Snapshot(), VirtualStop(clock, duration))

                enabled_count = len(feeds) - len(disabled)
                for name in feeds:
                    observed = requested_at[name]
                    if name in disabled:
                        self.assertEqual(observed, [], label)
                        continue
                    self.assertGreaterEqual(len(observed), 2, (label, name))
                    expected = overrides.get(name, default)
                    gaps = [later - earlier for earlier, later in zip(observed, observed[1:])]
                    # checked_at is recorded when a response completes, and due
                    # feeds share one writer, so allow request time for this feed
                    # and other simultaneously due feeds, but no extra sweep.
                    allowance = request_latency * enabled_count + 0.05
                    self.assertGreaterEqual(min(gaps), expected - 0.001,
                                            (label, name, min(gaps)))
                    self.assertLessEqual(max(gaps), expected + allowance,
                                         (label, name, max(gaps), expected))
    def test_malformed_settings_use_safe_defaults(self):
        control.write_json("settings.json", ["bad"])
        self.assertEqual(control.settings(), {"interval": 5, "feeds": {}, "feed_intervals": {}})
        self.assertEqual(control.interval(), 5)
        self.assertTrue(control.enabled("notices"))
        control.write_json("settings.json", {
            "interval": 0,
            "feeds": {"notices": "off", "placement_company": False},
        })
        self.assertEqual(control.settings(), {
            "interval": 5, "feeds": {"placement_company": False}, "feed_intervals": {},
        })
    def test_disabled_feed_preserves_snapshot_without_network(self):
        control.write_json("settings.json", {"feeds": {"notices": False, "placement_company": False, "internship_company": False}})
        blob = Snapshot()
        previous = {"feeds": {"notices": {"records": {"1": {"hash": "abc"}}}}}
        blob.upload_blob(json.dumps(previous), overwrite=True)
        with patch.object(poller.requests, "get") as request:
            poller.poll_feeds(blob)
        request.assert_not_called()
        self.assertEqual(json.loads(blob.data)["feeds"]["notices"]["records"], previous["feeds"]["notices"]["records"])
    def test_http_server_error_records_retry_after_and_keeps_polling(self):
        control.write_json("settings.json", {
            "interval": 5,
            "feeds": {"notices": True, "placement_company": False, "internship_company": False},
        })
        response = types.SimpleNamespace(
            status_code=503, headers={"Retry-After": "15"},
            raise_for_status=lambda: None,
        )
        blob = Snapshot()
        with patch.object(poller.requests, "get", return_value=response):
            poller.poll_feeds(blob)
        state = json.loads(blob.data)
        self.assertEqual(state["feeds"]["notices"]["retry_count"], 1)
        self.assertGreater(
            datetime.fromisoformat(state["feeds"]["notices"]["retry_until"]),
            datetime.now(timezone.utc) + timedelta(seconds=10),
        )
    def test_request_timeout_records_backoff_without_exiting_poller(self):
        control.write_json("settings.json", {
            "interval": 5,
            "feeds": {"notices": True, "placement_company": False, "internship_company": False},
        })
        blob = Snapshot()
        with patch.object(poller.requests, "get", side_effect=poller.requests.Timeout("temporary")):
            poller.poll_feeds(blob)
        state = json.loads(blob.data)
        self.assertEqual(state["feeds"]["notices"]["retry_count"], 1)
        self.assertIn("retry_until", state["feeds"]["notices"])
    def test_naive_saved_retry_timestamp_is_treated_as_utc(self):
        control.write_json("settings.json", {
            "interval": 5,
            "feeds": {"notices": True, "placement_company": False, "internship_company": False},
        })
        blob = Snapshot()
        blob.upload_blob(json.dumps({"feeds": {
            "notices": {"records": {}, "retry_count": 0,
                        "retry_until": "2000-01-01T00:00:00"},
        }}), overwrite=True)
        response = types.SimpleNamespace(
            status_code=200, headers={}, raise_for_status=lambda: None,
            json=lambda: {"results": []},
        )
        with patch.object(poller.requests, "get", return_value=response) as request:
            poller.poll_feeds(blob)
        request.assert_called_once()
        self.assertNotIn("retry_until", json.loads(blob.data)["feeds"]["notices"])
    def test_failed_notification_preserves_prior_feed_snapshot_and_retries(self):
        control.write_json("settings.json", {
            "interval": 5,
            "feeds": {"notices": True, "placement_company": False, "internship_company": False},
        })
        blob = Snapshot()
        response = types.SimpleNamespace(status_code=200, headers={}, raise_for_status=lambda: None)
        response.json = lambda: {"results": [{"id": 1, "title": "Original"}]}
        with patch.object(poller.requests, "get", return_value=response), patch.object(poller, "send_push"):
            poller.poll_feeds(blob)
        original = json.loads(blob.data)["feeds"]["notices"]["records"]
        response.json = lambda: {"results": [{"id": 1, "title": "Updated"}]}
        with patch.object(poller.requests, "get", return_value=response), \
             patch.object(poller, "send_push", side_effect=RuntimeError("temporary push failure")):
            poller.poll_feeds(blob)
        state = json.loads(blob.data)["feeds"]["notices"]
        self.assertEqual(state["records"], original)
        self.assertEqual(state["retry_count"], 1)
        self.assertEqual(control.read_json("statistics.json")["notices"]["push_failures"], 1)
    def test_first_internship_poll_baselines_then_change_pushes_only_its_topic(self):
        blob = Snapshot()
        response = types.SimpleNamespace(status_code=200, headers={}, raise_for_status=lambda: None)
        response.json = lambda: [{"companyName": "Example", "selected": "1"}]
        config = {"internship_company": poller.feeds()["internship_company"]}
        with patch.object(poller, "feeds", return_value=config), patch.object(poller.requests, "get", return_value=response), patch.object(poller, "send_push") as push:
            poller.poll_feeds(blob)
            push.assert_not_called()
            response.json = lambda: [{"companyName": "Example", "selected": "2"}]
            poller.poll_feeds(blob)
            self.assertEqual(push.call_args.args[0], poller.INTERNSHIP_TOPIC)
    def test_statistics_persist(self):
        control.metric("notices", "poll_attempts")
        control.metric("notices", "poll_attempts")
        self.assertEqual(control.read_json("statistics.json")["notices"]["poll_attempts"], 2)
    def test_malformed_statistics_are_replaced_without_crashing_metrics(self):
        control.write_json("statistics.json", ["bad"])
        control.metric("notices", "poll_attempts")
        self.assertEqual(
            control.read_json("statistics.json"),
            {"notices": {"poll_attempts": 1}},
        )
    def test_corrupt_or_malformed_snapshot_is_safely_rebaselined(self):
        blob = Snapshot()
        blob.data = b"{truncated"
        self.assertEqual(poller.load_state(blob), {"feeds": {}})
        blob.data = json.dumps({
            "feeds": {
                "notices": {"records": "bad", "retry_count": "bad"},
                "placement_company": "bad",
            },
        }).encode()
        state = poller.load_state(blob)
        self.assertEqual(state["feeds"]["notices"], {"retry_count": 0})
        self.assertNotIn("placement_company", state["feeds"])
    def test_worker_retries_cycle_error_without_exiting(self):
        snapshot = Snapshot()
        stop = StopAfterWaits(2)
        attempts = 0
        baseline_calls = []
        def poll_once(snapshot, *, baseline_feeds):
            nonlocal attempts
            attempts += 1
            baseline_calls.append(set(baseline_feeds))
            if attempts == 1:
                raise OSError("temporary")
            snapshot.data = b'{"feeds":{}}'
            return {"notices"}
        def wait_until_stopped(*_args, **_kwargs):
            return stop.wait(1)
        with patch.object(local, "poll_feeds", side_effect=poll_once), \
             patch.object(local, "wait_for_next_poll", side_effect=wait_until_stopped):
            local.poll_worker(snapshot, stop)
        self.assertEqual(attempts, 2)
        self.assertEqual(baseline_calls[0], baseline_calls[1])
        self.assertEqual(control.read_json("worker-health.json")["cycles"], 1)
    def test_mailbox_initialization_retries_transient_failure(self):
        expected = (object(), object())
        with patch.object(
            checker_status, "mailbox", side_effect=[OSError("temporary"), expected]
        ) as initialize:
            client, ref = checker_status.mailbox_until_available(
                "unused", "checker-status", NeverStop(), "test mailbox"
            )
        self.assertEqual((client, ref), expected)
        self.assertEqual(initialize.call_count, 2)
    def test_app_version_publisher_retries_after_unexpected_cycle_error(self):
        class FastForwardStop:
            def __init__(self):
                self.waits = 0
                self.clock = [1000.0]
            def is_set(self):
                return self.waits >= 2
            def wait(self, seconds):
                self.waits += 1
                self.clock[0] += 300 if self.waits == 1 else seconds
                return self.is_set()

        stop = FastForwardStop()
        client = object()
        with patch.object(checker_status, "mailbox_until_available", return_value=(client, object())), \
                patch.object(checker_status.time, "monotonic", side_effect=lambda: stop.clock[0]), \
             patch.object(app_versions, "publish_versions", side_effect=[RuntimeError("temporary"), 0]) as publish:
            checker_status.publish_app_versions("unused", "checker-status", stop)
        self.assertEqual(publish.call_count, 2)
        self.assertEqual(publish.call_args_list[0].args, (client,))

    def test_app_version_publisher_respects_saved_cadence_after_worker_restart(self):
        control.write_service_config({"cadences": {"app_versions": 300}})
        control.write_json("app-version-schedule.json", {
            "last_attempt_at": time.time() - 100,
            "rate_limit_until": 0,
        })
        stop = StopAfterWaits(1)
        with patch.object(checker_status, "mailbox_until_available", return_value=(object(), object())), \
                patch.object(app_versions, "publish_versions") as publish:
            checker_status.publish_app_versions("unused", "checker-status", stop)
        publish.assert_not_called()
    def test_github_rate_limit_sets_a_bounded_policy_retry(self):
        headers = Message()
        headers["X-RateLimit-Remaining"] = "0"
        headers["X-RateLimit-Reset"] = str(int(datetime.now(timezone.utc).timestamp()) + 120)
        error = HTTPError(
            "https://api.github.com/mock", 403, "rate limit exceeded", headers, io.BytesIO()
        )
        with patch.object(app_versions, "release_policy", side_effect=error), \
             patch.object(app_versions, "metric"), \
             patch.object(app_versions, "audit_event"):
            delay = app_versions.publish_versions(object())
        error.close()
        self.assertGreaterEqual(delay, 1)
        self.assertLessEqual(delay, app_versions.MAX_RATE_LIMIT_DELAY_SECONDS)
    @unittest.skipUnless(os.name == "posix", "Managed Home Lab path semantics are Linux-only")
    def test_active_release_record_recovers_to_previous_allowed_release(self):
        bootstrap = load_bootstrap()
        runtime = self.root / "runtime"
        runtime.mkdir()
        valid = self.root / "valid-release"
        valid.mkdir()
        missing = runtime / "releases" / "missing"
        with patch.object(bootstrap, "RUNTIME", runtime), \
             patch.object(bootstrap, "ROOT", valid), \
             patch.object(bootstrap, "SOURCE_ROOT", valid):
            bootstrap.write_json("active-release.json", {
                "path": str(missing), "previous": str(valid),
            })
            record = bootstrap.active_record()
            self.assertEqual(record["path"], str(valid))
            self.assertEqual(record["failed_path"], str(missing))
            self.assertEqual(bootstrap.read_json("rejected-release.json")["path"], str(missing))
    def test_bootstrap_loop_retries_transient_runtime_exception(self):
        bootstrap = load_bootstrap()
        runtime = self.root / "runtime"
        runtime.mkdir()
        stop = StopAfterWaits(2)
        args = types.SimpleNamespace(
            initial_release=None, handoff_token=None, previous_bootstrap=None,
        )
        parser = types.SimpleNamespace(exit=lambda code, message: (_ for _ in ()).throw(SystemExit(code)))
        with patch.object(bootstrap, "RUNTIME", runtime), \
             patch.object(bootstrap, "STOP", stop), \
             patch.object(bootstrap, "run_locked", side_effect=[RuntimeError("temporary"), ("stopped", {})]) as run:
            self.assertEqual(bootstrap.run_bootstrap_loop(args, self.root / "key.json", parser), 0)
        self.assertEqual(run.call_count, 2)
    @unittest.skipUnless(os.name == "posix", "Managed Home Lab path semantics are Linux-only")
    def test_repeated_ready_supervisor_crashes_roll_back_and_keep_bootstrap_running(self):
        bootstrap = load_bootstrap()
        runtime = self.root / "runtime"
        runtime.mkdir()
        current = self.root / "current-release"
        previous = self.root / "previous-release"
        current.mkdir()
        previous.mkdir()
        stop = StopAfterWaits(5)
        with patch.object(bootstrap, "RUNTIME", runtime), \
             patch.object(bootstrap, "ROOT", current), \
             patch.object(bootstrap, "SOURCE_ROOT", previous), \
             patch.object(bootstrap, "STOP", stop), \
             patch.object(bootstrap, "run_supervisor", return_value=(1, True)) as run:
            bootstrap.write_json("active-release.json", {
                "path": str(current), "previous": str(previous),
            })
            result = bootstrap.run_locked(self.root / "firebase-key.json")
            self.assertEqual(result[0], "stopped")
            self.assertEqual(run.call_count, 5)
            self.assertEqual(bootstrap.read_json("active-release.json")["path"], str(previous))
    @unittest.skipUnless(os.name == "posix", "Managed Home Lab path semantics are Linux-only")
    def test_runtime_start_exception_restores_previous_release(self):
        bootstrap = load_bootstrap()
        runtime = self.root / "runtime"
        candidate = runtime / "releases" / "candidate"
        previous = self.root / "previous-release"
        candidate.mkdir(parents=True)
        previous.mkdir()
        with patch.object(bootstrap, "RUNTIME", runtime), \
             patch.object(bootstrap, "ROOT", previous), \
             patch.object(bootstrap, "SOURCE_ROOT", previous), \
             patch.object(bootstrap, "STOP", threading.Event()), \
             patch.object(bootstrap, "run_supervisor", side_effect=OSError("spawn failed")):
            bootstrap.write_json("active-release.json", {
                "path": str(candidate), "previous": str(previous),
            })
            outcome, _ = bootstrap.run_locked(self.root / "firebase-key.json")
            self.assertEqual(outcome, "failed")
            self.assertEqual(bootstrap.read_json("active-release.json")["path"], str(previous))
            self.assertEqual(bootstrap.read_json("rejected-release.json")["path"], str(candidate))
    @unittest.skipUnless(os.name == "posix", "Bootstrap file promotion uses Linux path semantics")
    def test_healthy_bootstrap_handoff_installs_candidate_and_keeps_backup(self):
        updater = load_bootstrap_updater()
        runtime = self.root / "runtime"
        installed = self.root / "installed"
        candidate = runtime / "releases" / "candidate"
        runtime.mkdir()
        installed.mkdir()
        candidate.mkdir(parents=True)
        old_script = b"# previous launcher\n"
        new_script = b"# candidate launcher\n"
        (installed / "run_homelab.py").write_bytes(old_script)
        (candidate / "run_homelab.py").write_bytes(new_script)
        pending = {
            "version": "v1.1.4", "commit": "0123456789abcdef0123456789abcdef01234567",
            "previous_bootstrap_version": "v1.1.3",
            "previous_bootstrap_commit": "previous-commit",
        }
        (runtime / "pending-bootstrap-update.json").write_text("{}")
        (runtime / "bootstrap-transition.json").write_text("{}")

        with patch.object(updater, "RUNTIME", runtime), \
             patch.object(updater, "SOURCE_ROOT", installed):
            with patch.object(updater.subprocess, "run"):
                promotion = updater.commit_bootstrap_handoff(
                    candidate, pending, str(installed), str(installed)
                )
            self.assertEqual((installed / "run_homelab.py").read_bytes(), new_script)
            self.assertEqual(Path(promotion["backup"]).read_bytes(), old_script)
            self.assertFalse((runtime / "pending-bootstrap-update.json").exists())
            self.assertFalse((runtime / "bootstrap-transition.json").exists())
            active_bootstrap = updater.read_json("active-bootstrap.json")
            self.assertEqual(active_bootstrap["path"], str(installed))
            self.assertEqual(active_bootstrap["version"], "v1.1.4")
            self.assertEqual(active_bootstrap["commit"], "0123456789ab")
            self.assertEqual(active_bootstrap["backup"], promotion["backup"])
            self.assertEqual(updater.read_json("update-status.json")["state"], "awaiting_restart_confirmation")
            next_candidate = runtime / "releases" / "next"
            next_candidate.mkdir()
            next_script = b"# next candidate launcher\n"
            (next_candidate / "run_homelab.py").write_bytes(next_script)
            next_promotion = updater.promote_bootstrap(next_candidate, installed)
            self.assertEqual((installed / "run_homelab.py").read_bytes(), next_script)
            self.assertEqual(
                Path(next_promotion["backup"]).read_bytes(), new_script
            )
            self.assertEqual(
                list(runtime.glob("bootstrap-backup.py")),
                [runtime / "bootstrap-backup.py"],
            )
    @unittest.skipUnless(os.name == "posix", "Bootstrap atomic replacement is Linux-only")
    def test_bootstrap_file_is_restored_if_handoff_metadata_commit_fails(self):
        updater = load_bootstrap_updater()
        runtime = self.root / "runtime"
        installed = self.root / "installed"
        candidate = runtime / "releases" / "candidate"
        runtime.mkdir()
        installed.mkdir()
        candidate.mkdir(parents=True)
        old_script = b"# previous launcher\n"
        (installed / "run_homelab.py").write_bytes(old_script)
        (candidate / "run_homelab.py").write_bytes(b"# candidate launcher\n")
        pending = {
            "version": "v1.1.4",
            "commit": "0123456789abcdef0123456789abcdef01234567",
        }
        write_json = updater.write_json

        def fail_bootstrap_metadata(name, value):
            if name == "active-bootstrap.json":
                raise OSError("simulated metadata failure")
            write_json(name, value)

        with patch.object(updater, "RUNTIME", runtime), \
             patch.object(updater, "SOURCE_ROOT", installed), \
             patch.object(updater, "write_json", side_effect=fail_bootstrap_metadata):
            with self.assertRaisesRegex(OSError, "simulated metadata failure"):
                with patch.object(updater.subprocess, "run"):
                    updater.commit_bootstrap_handoff(
                        candidate, pending, str(installed), str(installed)
                    )
        self.assertEqual((installed / "run_homelab.py").read_bytes(), old_script)
    @unittest.skipUnless(os.name == "posix", "Installed bootstrap path semantics are Linux-only")
    def test_bootstrap_version_uses_persisted_metadata_after_launcher_promotion(self):
        installed = self.root / "installed"
        installed.mkdir()
        (installed / "run_homelab.py").write_text("# promoted launcher\n")
        control.write_json("active-bootstrap.json", {
            "path": str(installed), "version": "v1.1.4", "commit": "promoted-commit",
        })
        with patch.object(supervisor, "release_metadata", return_value={
            "version": "v1.1.3", "commit": "old-commit",
        }):
            self.assertEqual(supervisor.bootstrap_metadata(installed), {
                "version": "v1.1.4", "commit": "promoted-commit",
            })
    def test_malformed_bootstrap_metadata_falls_back_to_checkout_version(self):
        installed = self.root / "installed"
        installed.mkdir()
        control.write_json("active-bootstrap.json", {
            "path": ["invalid"], "version": "v1.1.4", "commit": "bad-commit",
        })
        with patch.object(supervisor, "release_metadata", return_value={
            "version": "v1.1.3", "commit": "checkout-commit",
        }):
            self.assertEqual(supervisor.bootstrap_metadata(installed), {
                "version": "v1.1.3", "commit": "checkout-commit",
            })
    def test_audit_event_writes_structured_details(self):
        control.audit_event("remote_command_completed", request_id="MOCK-REQ-1")
        handler = logging.getLogger("checker.audit").handlers[0]
        handler.flush()
        contents = (self.root / "audit.log").read_text()
        self.assertIn('remote_command_completed {"request_id":"MOCK-REQ-1"}', contents)
    def test_export_log_names_have_date_and_log_extension(self):
        self.assertEqual(
            control._archive_log_name(Path("checker.log.2026-12-03"), "2026-12-04"),
            "checker_2026-12-03.log",
        )
    def test_recent_filter_understands_ist_and_legacy_utc_lines(self):
        cutoff = datetime(2026, 12, 4, 12, 0, tzinfo=control.IST)
        data = (
            b"2026-12-04 05:00:00,000 INFO legacy UTC before window\n"
            b"2026-12-04 12:00:00,000 IST INFO at IST cutoff\n"
            b"2026-12-04 12:00:01,000 IST INFO within window\n"
            b"Traceback continuation\n"
        )
        result = control._recent_log_tail(data, cutoff)
        self.assertNotIn(b"legacy UTC before window", result)
        self.assertIn(b"at IST cutoff", result)
        self.assertIn(b"Traceback continuation", result)
    def test_firestore_command_results_use_native_instants(self):
        result = control.firestore_timestamp_fields({
            "feeds": {"notices": {"last_success": "2026-12-04T10:00:00+00:00"}},
            "update_status": {"at": 1796385600.0},
            "note": "leave ordinary strings unchanged",
        })
        self.assertEqual(result["feeds"]["notices"]["last_success"].tzinfo, timezone.utc)
        self.assertIsInstance(result["update_status"]["at"], datetime)
        self.assertEqual(result["update_status"]["at"].tzinfo, timezone.utc)
        self.assertEqual(result["note"], "leave ordinary strings unchanged")
    def test_log_formatter_and_rotation_use_ist_midnight(self):
        instant = datetime(2026, 12, 4, 18, 29, 59, tzinfo=timezone.utc).timestamp()
        record = SimpleNamespace(created=instant)
        formatter = control.ISTFormatter("%(asctime)s")
        self.assertEqual(formatter.formatTime(record), "2026-12-04 23:59:59,000 IST")
        handler = control.ISTTimedRotatingFileHandler(
            self.root / "timezone.log", when="midnight", utc=True,
            backupCount=2, encoding="utf-8",
        )
        try:
            rollover = datetime.fromtimestamp(handler.computeRollover(instant), timezone.utc)
            self.assertEqual(rollover, datetime(2026, 12, 4, 18, 30, tzinfo=timezone.utc))
        finally:
            handler.close()
        self.assertEqual(
            control._archive_log_name(Path("audit-supervisor.log"), "2026-12-04"),
            "checker_audit-supervisor_2026-12-04.log",
        )
    def _download_mock_export(self, mode):
        request_time = datetime.now(timezone.utc)
        refs = {name: FakeMailboxRef() for name in ("settings", "stats", "worker")}
        refs["logs"] = FakeMailboxRef({
            "state": "pending", "request_id": "MOCK-LOGS",
            "requested_at": request_time, "action": "logs", "range": mode,
            "previous_chunks": 0,
        })
        now = datetime.now(control.IST)
        yesterday = (now.date() - timedelta(days=1)).isoformat()
        recent = now.strftime("%Y-%m-%d %H:%M:%S,%f")[:-3]
        stale = (now - timedelta(hours=13)).strftime("%Y-%m-%d %H:%M:%S,%f")[:-3]
        (self.root / "checker.log").write_text(
            f"{stale} IST INFO outside recent window\n{recent} IST INFO active main\n")
        (self.root / f"checker.log.{yesterday}").write_text(f"{recent} IST INFO rotated main\n")
        (self.root / "supervisor.log").write_text(f"{recent} IST INFO active supervisor\n")
        (self.root / "bootstrap.log").write_text(f"{recent} IST INFO active bootstrap\n")
        (self.root / "audit.log").write_text(f"{recent} IST INFO previous audit\n")
        (self.root / "audit-supervisor.log").write_text(f"{recent} IST INFO active supervisor audit\n")
        stale = self.root / "checker.log.2026-11-20"
        stale.write_bytes(b"outside retention\n")
        os.utime(stale, (datetime.now().timestamp() - 8 * 86400,) * 2)
        with patch.dict(os.environ, {"CHECKER_MANAGED": "1"}), \
             patch.object(control, "cleanup_exports"), \
             patch.object(checker_status, "mailbox_ref", side_effect=lambda client, name: refs[name]):
            control.process_commands(FakeMailboxClient())
        log_ref = refs["logs"]
        encoded = "".join(
            log_ref.chunks.documents[name].data["data"]
            for name in sorted(log_ref.chunks.documents)
        )
        return log_ref.data, base64.b64decode(encoded)
    def test_recent_export_contains_active_dated_logs_and_audit_only(self):
        _, archive = self._download_mock_export("recent")
        today = datetime.now(control.IST).date().isoformat()
        yesterday = (datetime.now(control.IST).date() - timedelta(days=1)).isoformat()
        with zipfile.ZipFile(__import__("io").BytesIO(archive)) as bundle:
            names = set(bundle.namelist())
        self.assertIn(f"checker_{today}.log", names)
        self.assertIn(f"checker_supervisor_{today}.log", names)
        self.assertIn(f"checker_audit_{today}.log", names)
        self.assertIn(f"checker_audit-supervisor_{today}.log", names)
        self.assertIn(f"checker_{yesterday}.log", names)
        self.assertNotIn("checker_2026-11-20.log", names)
        with zipfile.ZipFile(__import__("io").BytesIO(archive)) as bundle:
            self.assertIn(b"active main", bundle.read(f"checker_{today}.log"))
            self.assertNotIn(b"outside recent window", bundle.read(f"checker_{today}.log"))
            self.assertIn(b"rotated main", bundle.read(f"checker_{yesterday}.log"))
    def test_seven_day_export_contains_rotated_logs_and_excludes_expired_files(self):
        _, archive = self._download_mock_export("all")
        today = datetime.now(control.IST).date().isoformat()
        with zipfile.ZipFile(__import__("io").BytesIO(archive)) as bundle:
            names = set(bundle.namelist())
            yesterday = (datetime.now(control.IST).date() - timedelta(days=1)).isoformat()
            self.assertIn(b"rotated main", bundle.read(f"checker_{yesterday}.log"))
        self.assertIn(f"checker_bootstrap_{today}.log", names)
        self.assertIn(f"checker_audit-supervisor_{today}.log", names)
        self.assertNotIn("checker_2026-11-20.log", names)
    def test_running_remote_command_lease_expires_after_ten_minutes(self):
        started = datetime.now(timezone.utc) - timedelta(seconds=control.COMMAND_LEASE_SECONDS + 1)
        refs = {name: FakeMailboxRef() for name in ("settings", "stats", "worker")}
        refs["logs"] = FakeMailboxRef({
            "state": "running", "request_id": "MOCK-STALE",
            "started_at": started, "action": "logs",
        })
        refs["worker"] = FakeMailboxRef({
            "state": "running", "request_id": "MOCK-LEGACY-STALE",
            "requested_at": started, "action": "restart_worker",
        })
        with patch.dict(os.environ, {"CHECKER_MANAGED": "1"}), \
             patch.object(control, "cleanup_exports") as cleanup, \
             patch.object(checker_status, "mailbox_ref", side_effect=lambda client, name: refs[name]):
            control.process_commands(FakeMailboxClient())
        cleanup.assert_not_called()
        self.assertEqual(refs["logs"].data["state"], "failed")
        self.assertEqual(refs["logs"].data["error"], "Command execution lease expired")
        self.assertEqual(refs["worker"].data["state"], "failed")

    def test_normal_mailbox_request_remains_valid_for_configured_slow_poll(self):
        started = datetime.now(timezone.utc) - timedelta(seconds=3601)
        control.write_service_config({"cadences": {"mailboxes": 3600}})
        refs = {name: FakeMailboxRef() for name in ("settings", "worker", "logs")}
        refs["stats"] = FakeMailboxRef({
            "state": "pending", "request_id": "MOCK-SLOW-STATS",
            "requested_at": started, "action": "stats",
        })
        with patch.dict(os.environ, {"CHECKER_MANAGED": "1"}), \
                patch.object(control, "cleanup_exports"), \
                patch.object(checker_status, "mailbox_ref", side_effect=lambda client, name: refs[name]):
            control.process_commands(FakeMailboxClient())
        self.assertEqual(refs["stats"].data["state"], "complete")
    def test_remote_settings_command_persists_and_audits_changed_values(self):
        requested_at = datetime.now(timezone.utc)
        refs = {name: FakeMailboxRef() for name in ("stats", "worker", "logs")}
        refs["settings"] = FakeMailboxRef({
            "state": "pending", "request_id": "MOCK-SETTINGS",
            "requested_at": requested_at, "action": "settings",
            "interval": 30, "feeds": {"notices": False},
        })
        with patch.dict(os.environ, {"CHECKER_MANAGED": "1"}), \
             patch.object(control, "cleanup_exports"), \
             patch.object(checker_status, "mailbox_ref", side_effect=lambda client, name: refs[name]):
            control.process_commands(FakeMailboxClient())
        self.assertEqual(control.interval(), 30)
        self.assertFalse(control.enabled("notices"))
        self.assertEqual(refs["settings"].data["state"], "complete")
        handler = logging.getLogger("checker.audit").handlers[0]
        handler.flush()
        contents = (self.root / "audit.log").read_text()
        self.assertIn('settings_changed {"changes":', contents)
        self.assertIn('"request_id":"MOCK-SETTINGS"', contents)
    def test_same_release_does_not_prepare_or_switch(self):
        release = __import__("io").BytesIO(b'{"tag_name":"v1.1.0"}')
        with patch.object(supervisor, "urlopen", return_value=release), patch.object(supervisor, "git", side_effect=["", "abc"]), patch.object(supervisor, "progress") as progress:
            self.assertIsNone(supervisor.stage_update("abc"))
            self.assertEqual(progress.call_args.args[0], "already_current")
    def test_divergent_release_rejected_before_switch(self):
        release = __import__("io").BytesIO(b'{"tag_name":"v1.1.0"}')
        with patch.object(supervisor, "urlopen", return_value=release), patch.object(supervisor, "git", side_effect=["", "new", "unrelated"]), patch.object(supervisor, "progress"):
            with self.assertRaisesRegex(ValueError, "forward update"):
                supervisor.stage_update("current")
    def test_worker_watchdog_allows_configured_interval_and_detects_stalls(self):
        with patch.object(supervisor, "scheduler_interval", return_value=5):
            self.assertFalse(supervisor.worker_health_stale({"last_cycle_at": 800}, now=1000))
            self.assertTrue(supervisor.worker_health_stale({"last_cycle_at": 600}, now=1000))
        with patch.object(supervisor, "scheduler_interval", return_value=1800):
            self.assertFalse(supervisor.worker_health_stale({"last_cycle_at": 1000}, now=2800))
            self.assertTrue(supervisor.worker_health_stale({"last_cycle_at": 800}, now=2800))
        self.assertTrue(supervisor.worker_health_stale({"last_cycle_at": "bad"}, now=1000))

    @unittest.skipUnless(os.name == "posix", "Managed Home Lab path semantics are Linux-only")
    def test_bootstrap_restores_previous_and_rejects_failed_candidate(self):
        import importlib.util
        fake_fcntl = types.SimpleNamespace()
        with patch.dict(sys.modules, {"fcntl": fake_fcntl}):
            spec = importlib.util.spec_from_file_location("test_bootstrap", Path(__file__).resolve().parents[1] / "run_homelab.py")
            bootstrap = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(bootstrap)
        runtime = self.root / '.local-checker'
        runtime.mkdir()
        candidate = runtime / 'releases' / 'broken'
        with patch.object(bootstrap, 'ROOT', self.root), patch.object(bootstrap, 'RUNTIME', runtime):
            self.assertTrue(bootstrap.restore_previous(
                {'previous': str(self.root)}, candidate, 'test failure'
            ))
            self.assertEqual(bootstrap.read_json('active-release.json')['path'], str(self.root))
            self.assertEqual(bootstrap.read_json('update-status.json')['state'], 'rolled_back')
            self.assertEqual(bootstrap.read_json('rejected-release.json')['path'], str(candidate))
            with self.assertRaises(ValueError):
                bootstrap.allowed_release(self.root.parent / 'outside')

if __name__ == "__main__": unittest.main()

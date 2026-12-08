"""Successful upstream contracts: diffs, feed switches and real FCM serialization."""
from datetime import datetime, timedelta, timezone
import itertools
import json
import unittest
from unittest.mock import patch

from firebase_admin import messaging
import poller
from run_local import Snapshot


class PollerContractTests(unittest.TestCase):
    def test_valid_json_error_shapes_preserve_notice_snapshot(self):
        feed = poller.feeds()["notices"]
        for payload in ({}, {"error": "temporary error"}, {"results": {}}, None, []):
            with self.subTest(payload=payload), patch.object(poller, "feeds", return_value={"notices": feed}), \
                    patch.object(poller.requests, "get") as get, patch.object(poller, "send_push") as push:
                blob = Snapshot()
                get.return_value = self.response(self.payload(feed))
                poller.poll_feeds(blob)
                records = json.loads(blob.data)["feeds"]["notices"]["records"]
                get.return_value = self.response(payload)
                poller.poll_feeds(blob)
                saved = json.loads(blob.data)["feeds"]["notices"]
                self.assertEqual(saved["records"], records)
                self.assertGreater(saved["retry_count"], 0)
                push.assert_not_called()

    def test_changed_url_does_not_send_old_etag_or_accept_unmatched_304(self):
        feed = poller.feeds()["placement_company"]
        for status in (304, 429):
            with self.subTest(status=status), patch.object(poller, "feeds", return_value={"placement_company": feed}), \
                    patch.object(poller.requests, "get") as get:
                blob = Snapshot()
                old = {"url": "https://results.channeli.in/2000/placement/company/index.json",
                       "etag": "old-season", "records": {"saved": {"hash": "old"}}}
                blob.upload_blob(json.dumps({"feeds": {"placement_company": old}}), overwrite=True)
                response = self.response([])
                response.status_code = status
                response.headers = {"Retry-After": "30"}
                get.return_value = response
                poller.poll_feeds(blob)
                self.assertNotIn("If-None-Match", get.call_args.kwargs["headers"])
                saved = json.loads(blob.data)["feeds"]["placement_company"]
                self.assertEqual(saved["records"], old["records"])
                self.assertGreater(saved["retry_count"], 0)
                poller.poll_feeds(blob)
                self.assertEqual(get.call_count, 1, "New-URL failures must still honor backoff")

    def payload(self, feed, revision=1):
        if feed["kind"] == "notice":
            return {"results": [{"id": 1, "title": f"Notice {revision}"}]}
        return [{"companyId": 1, "companyName": f"Company {revision}"}]

    def response(self, payload):
        class Response:
            status_code = 200
            headers = {"ETag": '"revision"'}

            def raise_for_status(self):
                pass

            def json(self):
                return payload
        return Response()

    def setUp(self):
        for name, replacement in (
            ("metric", lambda *a, **k: None),
            ("enabled", lambda name: True),
            ("feed_interval", lambda _name: 0),
        ):
            patcher = patch.object(poller, name, replacement)
            patcher.start()
            self.addCleanup(patcher.stop)

    def test_individual_intervals_skip_only_not_yet_due_feeds(self):
        definitions = poller.feeds()
        current = datetime(2026, 12, 7, tzinfo=timezone.utc)
        checked_ages = {"notices": 60, "placement_company": 40, "internship_company": 61}
        intervals = {"notices": 300, "placement_company": 30, "internship_company": 60}
        saved = {name: {
            "url": feed["url"], "checked_at": (current - timedelta(seconds=checked_ages[name])).isoformat(),
            "records": {"saved": {"hash": "prior"}},
        } for name, feed in definitions.items()}
        snapshot = Snapshot()
        snapshot.upload_blob(json.dumps({"feeds": saved}), overwrite=True)
        requested = []
        responses = {}
        for feed in definitions.values():
            response = self.response([])
            response.status_code = 304
            response.headers = {}
            responses[feed["url"]] = response

        with patch.object(poller, "now", return_value=current), \
                patch.object(poller, "feeds", return_value=definitions), \
                patch.object(poller, "feed_interval", side_effect=intervals.__getitem__), \
                patch.object(poller.requests, "get", side_effect=lambda url, **_: requested.append(url) or responses[url]):
            poller.poll_feeds(snapshot)

        self.assertCountEqual(requested, [definitions["placement_company"]["url"],
                                         definitions["internship_company"]["url"]])

    def test_process_start_rebaselines_existing_feed_without_alert_or_etag(self):
        feed = poller.feeds()["notices"]
        current = datetime(2026, 12, 7, tzinfo=timezone.utc)
        previous = {
            "url": feed["url"], "checked_at": current.isoformat(), "etag": '"old"',
            "records": {"1": {"hash": "old-hash"}},
            "last_push_accepted": "2026-12-06T00:00:00+00:00",
        }
        blob = Snapshot()
        blob.upload_blob(json.dumps({"feeds": {"notices": previous}}), overwrite=True)
        response = self.response(self.payload(feed, revision=2))

        with patch.object(poller, "now", return_value=current), \
                patch.object(poller, "feeds", return_value={"notices": feed}), \
                patch.object(poller.requests, "get", return_value=response) as get, \
                patch.object(poller, "send_push") as send:
            completed = poller.poll_feeds(blob, baseline_feeds={"notices"})

        saved = json.loads(blob.data)["feeds"]["notices"]
        expected_records, _ = poller.notices_diff({}, self.payload(feed, revision=2))
        self.assertEqual(completed, {"notices"})
        self.assertNotIn("If-None-Match", get.call_args.kwargs["headers"])
        self.assertEqual(saved["records"], expected_records)
        self.assertEqual(saved["last_push_accepted"], previous["last_push_accepted"])
        send.assert_not_called()

    def test_failed_startup_baseline_keeps_old_cache_and_retries_quietly(self):
        feed = poller.feeds()["notices"]
        current = datetime(2026, 12, 7, tzinfo=timezone.utc)
        previous = {
            "url": feed["url"], "checked_at": current.isoformat(), "etag": '"old"',
            "records": {"1": {"hash": "old-hash"}},
        }
        blob = Snapshot()
        blob.upload_blob(json.dumps({"feeds": {"notices": previous}}), overwrite=True)
        clock = [current]
        response = self.response(self.payload(feed, revision=2))
        with patch.object(poller, "now", side_effect=lambda: clock[0]), \
                patch.object(poller, "feeds", return_value={"notices": feed}), \
                patch.object(poller.requests, "get", side_effect=[poller.requests.Timeout("offline"), response]) as get, \
                patch.object(poller, "send_push") as send:
            self.assertEqual(poller.poll_feeds(blob, baseline_feeds={"notices"}), set())
            failed = json.loads(blob.data)["feeds"]["notices"]
            self.assertEqual(failed["records"], previous["records"])
            clock[0] = poller.parse_time(failed["retry_until"]) + timedelta(seconds=1)
            self.assertEqual(poller.poll_feeds(blob, baseline_feeds={"notices"}), {"notices"})

        self.assertEqual(get.call_count, 2)
        self.assertNotIn("If-None-Match", get.call_args_list[1].kwargs["headers"])
        send.assert_not_called()

    def test_expired_retry_overrides_feed_interval_but_bad_retry_state_does_not(self):
        feed = poller.feeds()["notices"]
        current = datetime(2026, 12, 7, tzinfo=timezone.utc)
        for retry_until, expected_calls in ((
                (current - timedelta(seconds=1)).isoformat(), 1), ("bad", 0)):
            with self.subTest(retry_until=retry_until), \
                    patch.object(poller, "now", return_value=current), \
                    patch.object(poller, "feeds", return_value={"notices": feed}), \
                    patch.object(poller, "feed_interval", return_value=300), \
                    patch.object(poller.requests, "get") as get:
                saved = {"url": feed["url"], "checked_at": current.isoformat(),
                         "retry_until": retry_until, "retry_count": 1,
                         "records": {"saved": {"hash": "old"}}}
                response = self.response([])
                response.status_code = 304
                response.headers = {}
                get.return_value = response
                blob = Snapshot()
                blob.upload_blob(json.dumps({"feeds": {"notices": saved}}), overwrite=True)
                poller.poll_feeds(blob)
                self.assertEqual(get.call_count, expected_calls)

    def test_failed_feed_retry_waits_at_least_its_configured_interval(self):
        feed = poller.feeds()["notices"]
        current = datetime(2026, 12, 7, tzinfo=timezone.utc)
        blob = Snapshot()
        with patch.object(poller, "now", return_value=current), \
                patch.object(poller, "feeds", return_value={"notices": feed}), \
                patch.object(poller, "feed_interval", return_value=300), \
                patch.object(poller.requests, "get", side_effect=poller.requests.Timeout("temporary")) as get:
            poller.poll_feeds(blob)
            saved = json.loads(blob.data)["feeds"]["notices"]
            self.assertEqual(poller.parse_time(saved["retry_until"]), current + timedelta(seconds=300))
            poller.poll_feeds(blob)
            self.assertEqual(get.call_count, 1)

    def test_each_feed_baselines_changes_and_deduplicates_with_correct_fcm_payload(self):
        expected = {
            "notices": (poller.NOTICE_TOPIC, "notice_update", "noticeboard_alerts"),
            "placement_company": (poller.PLACEMENT_TOPIC, "placement_result_update", "placement_v2_alerts"),
            "internship_company": (poller.INTERNSHIP_TOPIC, "placement_result_update", "placement_v2_alerts"),
        }
        for name, feed in poller.feeds().items():
            with self.subTest(feed=name), patch.object(poller, "feeds", return_value={name: feed}), \
                    patch.object(poller.firebase_admin, "get_app"), \
                    patch.object(poller.messaging, "send", return_value="test-message") as send, \
                    patch.object(poller.requests, "get") as get:
                blob = Snapshot()
                get.return_value = self.response(self.payload(feed))
                poller.poll_feeds(blob)
                send.assert_not_called()
                self.assertEqual(get.call_args.args[0], feed["url"])
                self.assertEqual(get.call_args.kwargs["timeout"], poller.REQUEST_TIMEOUT)
                poller.poll_feeds(blob)
                send.assert_not_called()
                self.assertEqual(get.call_args.kwargs["headers"]["If-None-Match"], '"revision"')

                get.return_value = self.response(self.payload(feed, 2))
                poller.poll_feeds(blob)
                send.assert_called_once()
                message = messaging._MessagingService.encode_message(send.call_args.args[0])
                topic, kind, channel = expected[name]
                self.assertEqual(message["topic"], topic)
                self.assertEqual(message["data"]["type"], kind)
                self.assertEqual(message["data"]["count"], "1")
                self.assertEqual(message["android"]["notification"]["channel_id"], channel)
                self.assertEqual(message["android"]["priority"], "high")
                self.assertTrue(all(isinstance(value, str) for value in message["data"].values()))
                self.assertLessEqual(len(message["notification"]["body"]), 500)
                poller.poll_feeds(blob)
                self.assertEqual(send.call_count, 1)

                # Removal/empty response becomes the new snapshot without a new-item alert.
                get.return_value = self.response({"results": []} if feed["kind"] == "notice" else [])
                poller.poll_feeds(blob)
                self.assertEqual(send.call_count, 1)
                self.assertEqual(json.loads(blob.data)["feeds"][name]["records"], {})

    def test_all_eight_feed_switch_combinations_request_only_enabled_feeds(self):
        feeds = poller.feeds()
        by_url = {feed["url"]: feed for feed in feeds.values()}
        for switches in itertools.product((False, True), repeat=3):
            enabled = dict(zip(feeds, switches))
            with self.subTest(enabled=enabled), \
                    patch.object(poller, "enabled", side_effect=enabled.__getitem__), \
                    patch.object(poller.requests, "get", side_effect=lambda url, **_: self.response(
                        self.payload(by_url[url]))) as get:
                poller.poll_feeds(Snapshot())
                self.assertCountEqual([call.args[0] for call in get.call_args_list], [
                    feed["url"] for name, feed in feeds.items() if enabled[name]
                ])

    def test_july_season_rollover_changes_results_urls_and_rebaselines_without_alert(self):
        june = datetime(2026, 6, 30, 23, 59, tzinfo=timezone.utc)
        july = datetime(2026, 7, 1, tzinfo=timezone.utc)
        with patch.object(poller, "now", return_value=june):
            self.assertEqual(poller.season_year(), 2025)
        with patch.object(poller, "now", return_value=july):
            self.assertEqual(poller.season_year(), 2026)
            current_feeds = poller.feeds()
            for name in ("placement_company", "internship_company"):
                feed = current_feeds[name]
                blob = Snapshot()
                blob.upload_blob(json.dumps({"feeds": {name: {
                    "url": feed["url"].replace("/2026/", "/2025/"),
                    "records": {"previous": {"hash": "old"}},
                }}}), overwrite=True)
                with patch.object(poller, "feeds", return_value={name: feed}), \
                        patch.object(poller.requests, "get", return_value=self.response(self.payload(feed))), \
                        patch.object(poller, "send_push") as push:
                    poller.poll_feeds(blob)
                    push.assert_not_called()
                    self.assertEqual(json.loads(blob.data)["feeds"][name]["url"], feed["url"])

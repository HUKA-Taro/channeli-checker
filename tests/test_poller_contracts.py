"""Successful upstream contracts: diffs, feed switches and real FCM serialization."""
from datetime import datetime, timedelta, timezone
import itertools
import json
import tempfile
import threading
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from google.api_core.exceptions import AlreadyExists
from firebase_admin import messaging
import poller
from run_local import Snapshot


class PollerContractTests(unittest.TestCase):
    def test_history_client_uses_the_checker_key_and_selected_database(self):
        credential = SimpleNamespace(
            project_id="placement-apps",
            get_credential=lambda: "disposable-credential",
        )
        with patch.object(poller.credentials, "Certificate", return_value=credential) as certificate, \
                patch.object(poller, "Client", return_value="history-client") as client:
            result = poller.notification_history_client(Path("checker-key.json"), "checker-status")
        self.assertEqual(result, "history-client")
        certificate.assert_called_once_with("checker-key.json")
        client.assert_called_once_with(
            project="placement-apps", credentials="disposable-credential",
            database="checker-status",
        )

    def test_outbox_write_uses_a_stable_document_and_seven_day_server_expiry(self):
        created = datetime(2026, 12, 15, tzinfo=timezone.utc)
        document = Mock()
        items = Mock()
        items.document.return_value = document
        items.stream.return_value = []
        client = Mock()
        client.collection.return_value.document.return_value.collection.return_value = items
        client.batch.return_value = Mock()
        item = {
            "id": "stable-id", "app_id": "noticeboardv2", "feed": "notices",
            "title": "Title", "body": "Body",
        }
        with patch.object(poller, "now", return_value=created):
            poller._write_broadcast_history(client, item)
        items.document.assert_called_once_with("stable-id")
        document.create.assert_called_once()
        self.assertEqual(
            document.create.call_args.args[0]["history_expires_at"],
            created + timedelta(days=7),
        )

    def test_history_retry_does_not_overwrite_admin_pin(self):
        items = Mock()
        document = items.document.return_value
        client = Mock()
        client.collection.return_value.document.return_value.collection.return_value = items
        document.create.side_effect = AlreadyExists("already written")
        item = {
            "id": "stable-id", "app_id": "placementv2", "feed": "placement_company",
            "title": "Title", "body": "Body",
        }
        with patch.object(poller, "prune_notification_history"):
            poller._write_broadcast_history(client, item)
        document.create.assert_called_once()
        document.set.assert_not_called()

    def test_history_outbox_persists_accepted_pushes_and_reloads_after_restart(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "notification-history-outbox.json"
            first = poller.NotificationHistoryOutbox(object(), path, threading.Event())
            self.assertTrue(first.enqueue("Title", "Body", "notices"))
            saved = json.loads(path.read_text(encoding="utf-8"))
            self.assertEqual(len(saved), 1)
            self.assertEqual(saved[0]["app_id"], "noticeboardv2")

            restarted = poller.NotificationHistoryOutbox(object(), path, threading.Event())
            self.assertEqual(restarted.pending, saved)

    def test_history_outbox_does_not_write_firestore_from_the_feed_thread(self):
        with tempfile.TemporaryDirectory() as directory:
            client = Mock()
            outbox = poller.NotificationHistoryOutbox(
                client, Path(directory) / "pending.json", threading.Event(),
            )
            self.assertTrue(outbox.enqueue("Title", "Body", "placement_company"))
            client.collection.assert_not_called()
            self.assertTrue((Path(directory) / "pending.json").is_file())

    def test_notification_history_schema_is_broadcast_only_and_expires_after_seven_days(self):
        current = datetime(2026, 12, 12, tzinfo=timezone.utc)
        with patch.object(poller, "now", return_value=current):
            document = poller.notification_history_document("Title", "Body", "notices")
        self.assertEqual(document["schema_version"], 1)
        self.assertEqual(document["title"], "Title")
        self.assertEqual(document["body"], "Body")
        self.assertEqual(document["feed"], "notices")
        self.assertEqual(document["source"], "checker")
        self.assertEqual(document["history_expires_at"], current + timedelta(days=7))
        self.assertFalse(document["pinned"])
        self.assertIsNone(document["pin_expires_at"])
        with self.assertRaises(ValueError):
            poller.notification_history_document("Title", "Body", "unknown")

    def test_history_is_recorded_only_after_fcm_acceptance(self):
        with patch.object(poller.firebase_admin, "get_app"), \
                patch.object(poller.messaging, "send", return_value="accepted") as send, \
                patch.object(poller, "record_broadcast_history") as history:
            result = poller.send_push("topic", "Title", "Body", {}, feed="notices")
        self.assertEqual(result, "accepted")
        send.assert_called_once()
        history.assert_called_once_with("Title", "Body", "notices")

        with patch.object(poller.firebase_admin, "get_app"), \
                patch.object(poller.messaging, "send", side_effect=RuntimeError("rejected")), \
                patch.object(poller, "record_broadcast_history") as history:
            with self.assertRaises(RuntimeError):
                poller.send_push("topic", "Title", "Body", {}, feed="notices")
        history.assert_not_called()
        self.assertEqual(self.audit.call_args.args, ("push_failed",))
        self.assertEqual(self.audit.call_args.kwargs["error_type"], "RuntimeError")

    def test_manual_test_has_distinct_audit_reason_and_no_history(self):
        with patch.object(poller, "_submit_push", return_value="accepted"), \
                patch.object(poller, "record_broadcast_history") as history:
            poller.send_push(poller.NOTICE_TOPIC, "Test", "Example", {"type": "test"})
        history.assert_not_called()
        attempt, accepted = self.audit.call_args_list
        self.assertEqual(attempt.kwargs["reason"], "manual_tray_test")
        self.assertEqual(accepted.kwargs["history"], "skipped")

    def test_failed_history_queue_does_not_turn_acceptance_into_send_failure(self):
        with patch.object(poller, "_submit_push", return_value="accepted") as send, \
                patch.object(poller, "record_broadcast_history", side_effect=OSError("offline")):
            result = poller.send_push(poller.NOTICE_TOPIC, "Title", "test",
                                      {"type": "notice_update"}, feed="notices")
        send.assert_called_once()
        self.assertEqual(result, "accepted")
        self.assertEqual(self.audit.call_args.kwargs["history"], "queue_failed")

    def test_history_retention_keeps_live_pins_and_caps_recent_records(self):
        current = datetime(2026, 12, 12, tzinfo=timezone.utc)
        records = []
        for index in range(105):
            created = current - timedelta(minutes=index)
            records.append((f"recent-{index}", {
                "created_at": created,
                "history_expires_at": current + timedelta(days=7),
                "pinned": False,
            }))
        records.extend([
            ("active-pin", {
                "created_at": current - timedelta(days=20),
                "history_expires_at": current - timedelta(days=13),
                "pinned": True,
                "pin_expires_at": current + timedelta(days=10),
            }),
            ("expired", {
                "created_at": current - timedelta(days=9),
                "history_expires_at": current - timedelta(days=2),
                "pinned": False,
            }),
        ])
        kept = poller.notification_history_retention_ids(records, current=current)
        self.assertEqual(len(kept), 100)
        self.assertIn("active-pin", kept)
        self.assertNotIn("expired", kept)
        self.assertIn("recent-0", kept)
        self.assertNotIn("recent-104", kept)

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

    def test_notice_change_log_includes_uploader_without_logging_notice_body(self):
        notice = {
            "id": 123,
            "title": "Test\nnotice",
            "datetimeCreated": "2026-12-17T05:50:00Z",
            "datetimeModified": "2026-12-17T05:51:00Z",
            "uploader": {"id": 456, "fullName": "Notice Uploader"},
            "content": "private or lengthy notice content is not logged",
        }

        poller.log_notice_changes([notice], {})
        self.audit.assert_called_once()
        self.assertEqual(self.audit.call_args.args, ("notice_change_detected",))
        record = self.audit.call_args.kwargs
        self.assertEqual(record["change"], "new")
        self.assertEqual(record["notice_id"], "123")
        self.assertEqual(record["title"], "Test notice")
        self.assertEqual(record["uploader_id"], "456")
        self.assertEqual(record["uploader_name"], "Notice Uploader")
        self.assertNotIn("content", record)
        self.assertNotIn("private or lengthy", str(record))

    def test_notice_change_log_marks_existing_notice_as_updated(self):
        notice = {"id": "notice-1", "title": "Updated", "uploader": {}}

        poller.log_notice_changes([notice], {"notice-1": {"hash": "old"}})
        record = self.audit.call_args.kwargs
        self.assertEqual(record["change"], "updated")
        self.assertIsNone(record["uploader_id"])
        self.assertIsNone(record["uploader_name"])

    def test_poll_logs_uploader_for_a_notice_change(self):
        feed = poller.feeds()["notices"]
        blob = Snapshot()
        baseline = {"results": [{"id": 1, "title": "Existing"}]}
        updated = {"results": [{
            "id": 1,
            "title": "III",
            "datetimeCreated": "2026-12-17T05:50:00Z",
            "datetimeModified": "2026-12-17T05:51:00Z",
            "uploader": {"id": 456, "fullName": "Notice Uploader"},
        }]}
        with patch.object(poller, "feeds", return_value={"notices": feed}), \
                patch.object(poller.requests, "get", side_effect=[
                    self.response(baseline), self.response(updated),
                ]), patch.object(poller, "_submit_push", return_value="accepted"), \
                patch.object(poller, "record_broadcast_history", return_value="doc-id"):
            poller.poll_feeds(blob)
            self.assertFalse(any(c.args[0] == "notice_change_detected"
                                 for c in self.audit.call_args_list))
            self.audit.reset_mock()
            poller.poll_feeds(blob)

        events = [c for c in self.audit.call_args_list
                  if c.args[0] in {"notice_change_detected", "push_attempt", "push_accepted"}]
        self.assertEqual([c.args[0] for c in events],
                         ["notice_change_detected", "push_attempt", "push_accepted"])
        self.assertEqual(len({c.kwargs["attempt_id"] for c in events}), 1)
        self.assertEqual(events[1].kwargs["body"], "III")
        self.assertEqual(events[2].kwargs["history_id"], "doc-id")
        record = events[0].kwargs
        self.assertEqual(record["change"], "updated")
        self.assertEqual(record["notice_id"], "1")
        self.assertEqual(record["uploader_name"], "Notice Uploader")

    def setUp(self):
        audit = patch.object(poller, "audit_event")
        self.audit = audit.start()
        self.addCleanup(audit.stop)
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
                    patch.object(poller, "record_broadcast_history") as history, \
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
                history.assert_called_once_with(
                    message["notification"]["title"], message["notification"]["body"], name,
                )
                poller.poll_feeds(blob)
                self.assertEqual(send.call_count, 1)

                # Noticeboard keeps its page-one behavior. Result indexes are
                # full lists, so removals are reported for company results.
                get.return_value = self.response({"results": []} if feed["kind"] == "notice" else [])
                poller.poll_feeds(blob)
                if feed["kind"] == "notice":
                    self.assertEqual(send.call_count, 1)
                    self.assertEqual(messaging._MessagingService.encode_message(
                        send.call_args.args[0])["notification"]["body"], "Notice 2")
                else:
                    self.assertEqual(send.call_count, 2)
                    removal = messaging._MessagingService.encode_message(send.call_args.args[0])
                    self.assertEqual(removal["data"]["count"], "1")
                    self.assertIn("1 removed", removal["notification"]["body"])
                self.assertEqual(json.loads(blob.data)["feeds"][name]["records"], {})

    def test_company_result_removals_are_reported_with_saved_labels(self):
        old_results = {"c1": {"hash": "old-1", "label": "Deleted company"},
                       "c2": {"hash": "old-2", "label": "Still there"}}
        records, changes, removed = poller.result_diff(old_results, [{"companyId": "c2", "companyName": "Changed company"}], "company")
        self.assertIn("c2", records)
        self.assertEqual(changes, [{"kind": "updated", "label": "Changed company"}])
        self.assertEqual(removed, [{"kind": "removed", "label": "Deleted company"}])

    def test_removed_legacy_records_without_labels_report_a_count(self):
        _records, _changes, removed = poller.result_diff(
            {"old-id": {"hash": "old"}}, [], "company",
        )
        self.assertEqual(removed, [{"kind": "removed", "label": ""}])
        body = poller.change_notification_body("Placement company results", [], removed)
        self.assertIn("1 removed", body)
        self.assertIn("names are unavailable", body)

    def test_failed_result_deletion_alert_keeps_the_last_good_snapshot(self):
        feed = poller.feeds()["placement_company"]
        previous = {
            "url": feed["url"], "checked_at": datetime.now(timezone.utc).isoformat(),
            "etag": None, "retry_count": 0,
            "records": {"company-1": {"hash": "saved", "label": "Removed company"}},
        }
        blob = Snapshot()
        blob.upload_blob(json.dumps({"feeds": {"placement_company": previous}}), overwrite=True)
        response = self.response([])
        with patch.object(poller, "feeds", return_value={"placement_company": feed}), \
                patch.object(poller.requests, "get", return_value=response), \
                patch.object(poller, "send_push", side_effect=RuntimeError("temporary FCM failure")):
            poller.poll_feeds(blob)
        saved = json.loads(blob.data)["feeds"]["placement_company"]
        self.assertEqual(saved["records"], previous["records"])
        self.assertEqual(saved["retry_count"], 1)
        self.assertIn("retry_until", saved)

    def test_many_change_summary_lists_names_until_safe_fcm_topic_budget(self):
        changes = [{"kind": "updated", "label": f"Company {index:02d}"} for index in range(15)]
        body = poller.change_notification_body("Placement company results", changes, [])
        self.assertIn("15 updated", body)
        for index in range(15):
            self.assertIn(f"Company {index:02d}", body)
        with patch.object(poller.firebase_admin, "get_app"), \
                patch.object(poller.messaging, "send") as send:
            poller.send_push("placement_v2_alerts", "Placement results updated", body,
                             {"type": "placement_result_update", "feed": "placement_company", "count": 15})
        payload = messaging._MessagingService.encode_message(send.call_args.args[0])
        self.assertLessEqual(len(json.dumps(payload, ensure_ascii=False).encode("utf-8")), 2048)

    def test_two_hundred_word_notification_is_preserved_by_fcm_history_and_outbox(self):
        body = " ".join(f"word{index:03d}" for index in range(200))
        with patch.object(poller.firebase_admin, "get_app"), \
                patch.object(poller.messaging, "send") as send, \
                patch.object(poller, "record_broadcast_history") as history:
            poller.send_push("noticeboard_v2_alerts", "Long diagnostic", body,
                             {"type": "notice_update", "count": 200}, feed="notices")
        payload = messaging._MessagingService.encode_message(send.call_args.args[0])
        self.assertEqual(payload["notification"]["body"], body)
        self.assertLessEqual(len(json.dumps(payload, ensure_ascii=False).encode("utf-8")), 2048)
        self.assertEqual(history.call_args.args[1], body)
        self.assertEqual(len(body.split()), 200)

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

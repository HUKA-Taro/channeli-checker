"""Firestore integration checks, run only by the dedicated emulator CI job."""

from datetime import datetime, timezone
import os
from pathlib import Path
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch
from uuid import uuid4

import requests
from google.cloud.firestore import Client, SERVER_TIMESTAMP
from google.oauth2 import service_account

import checker_status
import runtime_control
import remote_commands


PROJECT = "demo-checker-ci"
DATABASE = "checker-status"
EMULATOR_HOST = os.environ.get("FIRESTORE_EMULATOR_HOST")


@unittest.skipUnless(EMULATOR_HOST, "Requires the dedicated Firestore emulator CI job")
class FirestoreEmulatorIntegrationTests(unittest.TestCase):
    def test_log_download_cleanup_uses_atomic_sdk_preconditions(self):
        ref = checker_status.mailbox_ref(self.client, "logs")
        ref.set({})
        arguments = SimpleNamespace(restart_worker=False, logs="recent", stats=False,
                                    output=str(runtime_control.RUNTIME / "download.zip"))
        with patch.dict(os.environ, {"CHECKER_MANAGED": "1"}), \
                patch.object(runtime_control, "audit_event"), \
                patch.object(remote_commands.time, "sleep", side_effect=lambda _:
                             runtime_control.process_commands(self.client)):
            self.assertEqual(remote_commands.execute(self.client, arguments), 0)
        result = ref.get().to_dict()
        self.assertFalse(result["chunks_available"])
        self.assertIn("downloaded_at", result)
        self.assertEqual(ref.collection("chunks").document("0000").get().to_dict()["data"], "")

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        runtime = patch.object(runtime_control, "RUNTIME", Path(directory.name))
        runtime.start()
        self.addCleanup(runtime.stop)

    @classmethod
    def setUpClass(cls):
        credential = service_account.Credentials.from_service_account_file(
            os.environ["FIREBASE_TEST_KEY"]
        )
        cls.client = Client(project=PROJECT, credentials=credential, database=DATABASE)
        cls.rest_root = (
            f"http://{EMULATOR_HOST}/v1/projects/{PROJECT}/databases/{DATABASE}/documents"
        )

    @classmethod
    def tearDownClass(cls):
        cls.client.close()

    def test_worker_heartbeat_updates_firestore_and_combines_feed_health(self):
        checked = datetime.now(timezone.utc).isoformat()
        feeds = {
            "notices": {"checked_at": checked, "retry_count": 0},
            "placement_company": {"checked_at": checked, "retry_count": 1},
            "internship_company": {"checked_at": checked, "retry_count": 0},
        }
        host_id = f"ci-{uuid4().hex}"

        self.assertTrue(checker_status.publish_heartbeat(self.client, host_id, feeds))

        roster = self.client.document("checker_status/hosts").get().to_dict()
        public = self.client.document("checker_status/public").get().to_dict()
        self.assertIn(host_id, roster["hosts"])
        self.assertTrue(roster["hosts"][host_id]["feeds"]["notices"])
        self.assertFalse(roster["hosts"][host_id]["feeds"]["placement_company"])
        self.assertTrue(roster["hosts"][host_id]["feeds"]["internship_company"])
        self.assertTrue(public["notices"])
        self.assertFalse(public["placement_company"])
        self.assertTrue(public["internship_company"])
        self.assertIsInstance(public["updated_at"], datetime)

    def test_named_mailboxes_persist_settings_stats_and_worker_restart(self):
        with tempfile.TemporaryDirectory() as directory:
            runtime = Path(directory)
            with patch.object(runtime_control, "RUNTIME", runtime), patch.dict(
                os.environ, {"CHECKER_MANAGED": "1"},
            ):
                runtime_control.write_json("statistics.json", {"notices": {"poll_successes": 7}})
                runtime_control.write_json("runtime.json", {"runtime_version": "vCI"})
                runtime_control.write_json("update-status.json", {"state": "already_current"})
                settings_ref = checker_status.mailbox_ref(self.client, "settings")
                stats_ref = checker_status.mailbox_ref(self.client, "stats")
                worker_ref = checker_status.mailbox_ref(self.client, "worker")
                requests_by_ref = (
                    (settings_ref, "settings-ci", "settings", {
                        "interval": 15,
                        "feeds": {"notices": False, "placement_company": True},
                        "feed_intervals": {"placement_company": 300,
                                           "internship_company": 1800},
                    }),
                    (stats_ref, "stats-ci", "stats", {}),
                    (worker_ref, "worker-ci", "restart_worker", {}),
                )
                for reference, request_id, action, extra in requests_by_ref:
                    reference.set({
                        "request_id": request_id,
                        "requested_at": SERVER_TIMESTAMP,
                        "state": "pending",
                        "action": action,
                        **extra,
                    })

                with patch.object(runtime_control, "_next_cleanup", 0), patch.object(
                    runtime_control, "audit_event",
                ):
                    runtime_control.process_commands(self.client)

                settings_doc = settings_ref.get().to_dict()
                self.assertEqual(settings_doc["state"], "complete")
                saved_settings = runtime_control.read_json("settings.json")
                self.assertEqual(saved_settings["interval"], 15)
                self.assertFalse(saved_settings["feeds"]["notices"])
                self.assertTrue(saved_settings["feeds"]["placement_company"])
                self.assertEqual(saved_settings["feed_intervals"], {
                    "placement_company": 300, "internship_company": 1800,
                })
                self.assertTrue((runtime / "restart-worker").exists())

                settings_ref.set({
                    "request_id": "settings-clear-feed-ci", "requested_at": SERVER_TIMESTAMP,
                    "state": "pending", "action": "settings",
                    "feed_intervals": {"placement_company": None},
                })
                with patch.object(runtime_control, "_next_cleanup", 0), patch.object(
                    runtime_control, "audit_event",
                ):
                    runtime_control.process_commands(self.client)
                self.assertEqual(runtime_control.read_json("settings.json")["feed_intervals"], {
                    "internship_company": 1800,
                })

                settings_ref.set({
                    "request_id": "settings-reset-ci", "requested_at": SERVER_TIMESTAMP,
                    "state": "pending", "action": "settings", "reset": True,
                })
                with patch.object(runtime_control, "_next_cleanup", 0), patch.object(
                    runtime_control, "audit_event",
                ):
                    runtime_control.process_commands(self.client)
                reset_settings = runtime_control.read_json("settings.json")
                self.assertEqual(reset_settings["interval"], 5)
                self.assertEqual(reset_settings["feed_intervals"], {})
                self.assertTrue(runtime_control.enabled("notices"))

                stats_doc = stats_ref.get().to_dict()
                self.assertEqual(stats_doc["state"], "complete")
                self.assertEqual(stats_doc["result"]["runtime"]["runtime_version"], "vCI")
                self.assertEqual(stats_doc["result"]["statistics"]["notices"]["poll_successes"], 7)
                self.assertEqual(stats_doc["result"]["settings"]["interval"], 15)
                self.assertEqual(worker_ref.get().to_dict()["state"], "complete")

    def test_mobile_firestore_rules_allow_exact_reads_but_deny_admin_paths(self):
        device_hash = "c" * 64
        self.client.document("checker_status/public").set({
            "updated_at": SERVER_TIMESTAMP,
            "notices": True,
        })
        self.client.document("app_versions/noticeboardv2").set({"minimum_build": 1})
        self.client.document(f"blocked_devices/{device_hash}").set({"blocked": True})
        self.client.document("noticeboard_devices/23118001_test").set({"name": "Test"})

        self.assertEqual(requests.get(f"{self.rest_root}/checker_status/public", timeout=5).status_code, 200)
        self.assertEqual(requests.get(f"{self.rest_root}/app_versions/noticeboardv2", timeout=5).status_code, 200)
        self.assertEqual(requests.get(f"{self.rest_root}/blocked_devices/{device_hash}", timeout=5).status_code, 200)
        self.assertEqual(requests.get(f"{self.rest_root}/blocked_devices", timeout=5).status_code, 403)
        self.assertEqual(
            requests.patch(
                f"{self.rest_root}/blocked_devices/{device_hash}",
                json={"fields": {"blocked": {"booleanValue": False}}}, timeout=5,
            ).status_code,
            403,
        )
        self.assertEqual(
            requests.get(f"{self.rest_root}/noticeboard_devices/23118001_test", timeout=5).status_code,
            403,
        )

    def test_settings_boundaries_reject_invalid_values_without_changing_saved_settings(self):
        with tempfile.TemporaryDirectory() as directory, patch.object(
            runtime_control, "RUNTIME", Path(directory)
        ), patch.dict(os.environ, {"CHECKER_MANAGED": "1"}), patch.object(
            runtime_control, "audit_event"
        ):
            ref = checker_status.mailbox_ref(self.client, "settings")
            for interval in (1, 1800, 5):
                ref.set({"request_id": uuid4().hex, "requested_at": SERVER_TIMESTAMP,
                         "state": "pending", "action": "settings", "interval": interval})
                runtime_control.process_commands(self.client)
                self.assertEqual(ref.get().to_dict()["state"], "complete")
                self.assertEqual(runtime_control.read_json("settings.json")["interval"], interval)
            saved = runtime_control.read_json("settings.json")
            for extra in ({"interval": 0}, {"interval": 1801}, {"interval": True},
                          {"interval": "5"}, {"feeds": {"unknown": True}},
                          {"feeds": {"notices": "false"}},
                          {"feed_intervals": {"notices": 0}},
                          {"feed_intervals": {"placement_company": 1801}},
                          {"feed_intervals": {"unknown": 30}},
                          {"feed_intervals": {"notices": True}}):
                with self.subTest(extra=extra):
                    ref.set({"request_id": uuid4().hex, "requested_at": SERVER_TIMESTAMP,
                             "state": "pending", "action": "settings", **extra})
                    runtime_control.process_commands(self.client)
                    self.assertEqual(ref.get().to_dict()["state"], "failed")
                    self.assertEqual(runtime_control.read_json("settings.json"), saved)


if __name__ == "__main__":
    unittest.main()

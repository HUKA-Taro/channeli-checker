"""Firestore integration checks, run only by the dedicated emulator CI job."""

from datetime import datetime, timedelta, timezone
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
import poller
import runtime_control
import remote_commands
import runtime_supervisor


PROJECT = "demo-checker-ci"
DATABASE = "checker-status"
EMULATOR_HOST = os.environ.get("FIRESTORE_EMULATOR_HOST")
AUTH_EMULATOR_HOST = os.environ.get("FIREBASE_AUTH_EMULATOR_HOST")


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

    def test_expiry_cleanup_cannot_clear_chunks_reused_by_a_newer_export(self):
        ref = checker_status.mailbox_ref(self.client, "logs")
        chunk = ref.collection("chunks").document("0000")
        ref.set({
            "request_id": "old-export", "state": "complete", "chunks_available": True,
            "completed_at": datetime.now(timezone.utc) - timedelta(days=2),
            "result": {"chunks": 1},
        })
        chunk.set({"data": "old-export-data"})
        client = self.client
        real_batch = client.batch

        class DelayedBatch:
            def __init__(self):
                self.inner = real_batch()

            def update(self, *args, **kwargs):
                self.inner.update(*args, **kwargs)

            def commit(self, **kwargs):
                ref.set({
                    "request_id": "new-export", "state": "complete",
                    "chunks_available": True, "completed_at": SERVER_TIMESTAMP,
                    "result": {"chunks": 1},
                })
                chunk.set({"data": "new-export-data"})
                return self.inner.commit(**kwargs)

        class ClientProxy:
            def batch(self):
                return DelayedBatch()

            def write_option(self, **kwargs):
                return client.write_option(**kwargs)

        with patch.object(checker_status, "mailbox_ref", return_value=ref):
            runtime_control.cleanup_exports(ClientProxy())
        saved = ref.get().to_dict()
        self.assertEqual(saved["request_id"], "new-export")
        self.assertTrue(saved["chunks_available"])
        self.assertEqual(chunk.get().to_dict()["data"], "new-export-data")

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

                with patch.object(runtime_control, "audit_event"):
                    runtime_control.process_commands(self.client)

                settings_doc = settings_ref.get().to_dict()
                self.assertEqual(settings_doc["state"], "complete")
                saved_settings = runtime_control.read_json("settings.json")
                # The sidecar retains the true default; the shared file mirrors
                # the slowest feed so older runtimes do not poll too frequently.
                self.assertEqual(runtime_control.settings()["interval"], 15)
                self.assertEqual(saved_settings["interval"], 1800)
                self.assertTrue(saved_settings["feed_intervals_sidecar"])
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
                with patch.object(runtime_control, "audit_event"):
                    runtime_control.process_commands(self.client)
                self.assertEqual(runtime_control.read_json("settings.json")["feed_intervals"], {
                    "internship_company": 1800,
                })

                settings_ref.set({
                    "request_id": "settings-reset-ci", "requested_at": SERVER_TIMESTAMP,
                    "state": "pending", "action": "settings", "reset": True,
                })
                with patch.object(runtime_control, "audit_event"):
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

    def test_settings_mailbox_applies_per_feed_intervals_with_sidecar(self):
        with tempfile.TemporaryDirectory() as directory, \
                patch.object(runtime_control, "RUNTIME", Path(directory)), \
                patch.dict(os.environ, {"CHECKER_MANAGED": "1"}):
            ref = checker_status.mailbox_ref(self.client, "settings")
            ref.set({
                "request_id": f"feed-settings-{uuid4().hex}",
                "requested_at": SERVER_TIMESTAMP,
                "state": "pending", "action": "settings",
                "feed_intervals": {"placement_company": 120},
            })
            with patch.object(runtime_control, "audit_event"):
                runtime_control.process_commands(self.client)
            result = ref.get().to_dict()
            self.assertEqual(result["state"], "complete")
            self.assertEqual(result["result"]["feed_intervals"], {"placement_company": 120})
            self.assertEqual(
                runtime_control.read_json("settings.json")["feed_intervals"],
                {"placement_company": 120},
            )

    def test_fresh_settings_request_deletes_old_fields_with_firestore_precondition(self):
        ref = checker_status.mailbox_ref(self.client, "settings")
        ref.set({
            "request_id": "stale-settings",
            "requested_at": SERVER_TIMESTAMP,
            "action": "settings",
            "state": "complete",
            "reset": True,
            "interval": 60,
            "feeds": {"internship_company": True},
            "feed_intervals": {"placement_company": 300, "internship_company": 600},
            "future_mailbox_field": "old value",
            "result": {"interval": 60},
            "error": "stale error",
        })
        previous = ref.get(timeout=5)
        command = {
            "request_id": f"fresh-settings-{uuid4().hex}",
            "requested_at": SERVER_TIMESTAMP,
            "action": "settings",
            "state": "pending",
            "reset": True,
        }
        ref.update(
            checker_status.fresh_mailbox_request_fields(command, previous.to_dict()),
            option=self.client.write_option(last_update_time=previous.update_time),
            timeout=5,
            retry=None,
        )
        pending = ref.get(timeout=5).to_dict()
        self.assertTrue(pending["reset"])
        for field in ("interval", "feeds", "feed_intervals", "future_mailbox_field",
                      "result", "error"):
            with self.subTest(field=field):
                self.assertNotIn(field, pending)

        with patch.dict(os.environ, {"CHECKER_MANAGED": "1"}), \
                patch.object(runtime_control, "audit_event"):
            runtime_control.process_commands(self.client)
        completed = ref.get(timeout=5).to_dict()
        self.assertEqual(completed["state"], "complete")
        self.assertEqual(completed["result"], {
            "interval": 5, "feeds": {}, "feed_intervals": {},
        })
        self.assertEqual(runtime_control.settings(), {
            "interval": 5, "feeds": {}, "feed_intervals": {},
        })

    def test_power_cadence_and_timed_module_controls_use_native_firestore_timestamps(self):
        power_ref = checker_status.mailbox_ref(self.client, "power")
        power_ref.delete()
        try:
            with tempfile.TemporaryDirectory() as directory, \
                    patch.object(runtime_control, "RUNTIME", Path(directory)), \
                    patch.object(runtime_supervisor, "audit_event"), \
                    patch("checker_status.mailbox", return_value=(self.client, object())), \
                    patch("checker_status.mailbox_ref", return_value=power_ref), \
                    patch("sys.stdout"):
                remote_commands.execute_control(self.client, {
                    "kind": "power", "action": "off", "duration_seconds": 604800,
                })
                controller = runtime_supervisor.PowerController("unused-key")
                result = controller.poll(force=True)
                self.assertEqual(result["transition"], "paused")
                paused = power_ref.get().to_dict()
                self.assertEqual(paused["desired_state"], "paused")
                self.assertEqual(paused["applied_state"], "paused")
                self.assertIsInstance(paused["resume_at"], datetime)
                self.assertIsNone(paused["power_resume_after_seconds"])

                remote_commands.execute_control(self.client, {
                    "kind": "module", "name": "heartbeat", "action": "off",
                    "duration_seconds": 432000,
                })
                controller.poll(force=True)
                paused = power_ref.get().to_dict()
                self.assertFalse(paused["modules"]["heartbeat"])
                self.assertIsInstance(paused["module_resume_at"]["heartbeat"], datetime)
                self.assertEqual(paused["module_resume_after_seconds"], {})

                remote_commands.execute_control(self.client, {
                    "kind": "cadence", "name": "mailboxes", "action": "set", "seconds": 3600,
                })
                controller.poll(force=True)
                paused = power_ref.get().to_dict()
                self.assertEqual(paused["cadences"]["mailboxes"], 3600)
                self.assertEqual(paused["applied_request_id"], paused["request_id"])
        finally:
            power_ref.delete()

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

    def test_device_registry_accepts_optional_app_metadata_and_rejects_invalid_values(self):
        def create_registry_record(account_id, *, version, build, device_hash=None):
            collection = "noticeboard_devices"
            document_id = account_id
            if device_hash is not None:
                collection = f"{collection}/{account_id}/devices"
                document_id = device_hash
            fields = {
                "name": {"stringValue": "Test Student"},
                "enrollmentNumber": {"stringValue": account_id[:8]},
                "appVersion": {"stringValue": version},
                "buildNumber": {"integerValue": str(build)},
            }
            if device_hash is not None:
                fields["androidIdHash"] = {"stringValue": device_hash}
            document = (
                f"projects/{PROJECT}/databases/{DATABASE}/documents/"
                f"{collection}/{document_id}"
            )
            return requests.post(
                f"{self.rest_root}:commit",
                json={"writes": [{
                    "update": {"name": document, "fields": fields},
                    "updateTransforms": [
                        {"fieldPath": "firstSeenAt", "setToServerValue": "REQUEST_TIME"},
                        {"fieldPath": "lastSeenAt", "setToServerValue": "REQUEST_TIME"},
                    ],
                    "currentDocument": {"exists": False},
                }]},
                timeout=5,
            )

        self.assertEqual(
            create_registry_record("23118001_Test", version="2.2.0", build=19).status_code,
            200,
        )
        self.assertEqual(
            create_registry_record(
                "23118002_Test", version="2.2", build=19,
            ).status_code,
            403,
        )
        self.assertEqual(
            create_registry_record(
                "23118003_Test", version="2.2.0", build=0,
                device_hash="a" * 64,
            ).status_code,
            403,
        )

    def test_notification_history_and_installation_rules(self):
        notification_id = f"rules-{uuid4().hex}"
        uid = f"rules-user-{uuid4().hex}"
        history_ref = self.client.document(
            f"notification_history/noticeboardv2/items/{notification_id}"
        )
        target_ref = self.client.document(
            f"notification_targets/{uid}/items/{notification_id}"
        )
        installation_ref = self.client.document(f"notification_installations/{uid}")
        self.addCleanup(history_ref.delete)
        self.addCleanup(target_ref.delete)
        self.addCleanup(installation_ref.delete)
        history_ref.set({
            "schema_version": 1, "title": "Test", "body": "Broadcast",
            "feed": "notices", "source": "checker", "created_at": SERVER_TIMESTAMP,
            "history_expires_at": datetime.now(timezone.utc) + timedelta(days=7),
            "pinned": False, "pin_expires_at": None,
        })
        target_ref.set({
            "schema_version": 1, "title": "Private", "body": "Targeted",
            "feed": "notices", "source": "admin", "created_at": SERVER_TIMESTAMP,
            "history_expires_at": datetime.now(timezone.utc) + timedelta(days=7),
            "pinned": False, "pin_expires_at": None,
        })
        installation_ref.set({
            "app_id": "noticeboardv2", "fcm_token": "emulator-token",
            "android_id_hash": "d" * 64, "updated_at": SERVER_TIMESTAMP,
        })

        history_path = f"{self.rest_root}/notification_history/noticeboardv2/items/{notification_id}"
        target_path = f"{self.rest_root}/notification_targets/{uid}/items/{notification_id}"
        installation_path = f"{self.rest_root}/notification_installations/{uid}"
        self.assertEqual(requests.get(history_path, timeout=5).status_code, 200)
        self.assertEqual(requests.get(target_path, timeout=5).status_code, 403)
        self.assertEqual(requests.get(installation_path, timeout=5).status_code, 403)
        self.assertEqual(
            requests.get(f"{self.rest_root}/notification_history/unknown_app/items/{notification_id}",
                         timeout=5).status_code,
            403,
        )
        self.assertEqual(
            requests.patch(
                history_path,
                json={"fields": {"title": {"stringValue": "Client edit"}}},
                timeout=5,
            ).status_code,
            403,
        )

    def test_checker_history_writer_persists_a_stable_emulator_record(self):
        notification_id = f"checker-history-{uuid4().hex}"
        app_id = "noticeboardv2"
        ref = self.client.document(
            f"notification_history/{app_id}/items/{notification_id}"
        )
        self.addCleanup(ref.delete)
        poller._write_broadcast_history(self.client, {
            "id": notification_id,
            "app_id": app_id,
            "feed": "notices",
            "title": "Checker history test",
            "body": "Saved after FCM acceptance",
        })
        saved = ref.get(timeout=5).to_dict()
        self.assertEqual(saved["title"], "Checker history test")
        self.assertEqual(saved["feed"], "notices")
        self.assertEqual(saved["source"], "checker")
        self.assertIsInstance(saved["created_at"], datetime)
        self.assertEqual(
            saved["history_expires_at"],
            saved["created_at"] + timedelta(days=7),
        )
        self.assertEqual(
            requests.post(
                f"{self.rest_root}/notification_history/noticeboardv2/items",
                json={"fields": {"title": {"stringValue": "Client create"}}},
                timeout=5,
            ).status_code,
            403,
        )

    @unittest.skipUnless(AUTH_EMULATOR_HOST, "Requires the disposable Auth emulator")
    def test_authenticated_clients_cannot_write_public_history_and_private_reads_are_uid_scoped(self):
        auth_response = requests.post(
            f"http://{AUTH_EMULATOR_HOST}/identitytoolkit.googleapis.com/v1/accounts:signUp",
            params={"key": "emulator-test-key"},
            json={"returnSecureToken": True},
            timeout=5,
        )
        self.assertEqual(auth_response.status_code, 200, auth_response.text)
        authentication = auth_response.json()
        uid = authentication["localId"]
        headers = {"Authorization": f"Bearer {authentication['idToken']}"}
        private_id = uuid4().hex
        target_ref = self.client.document(f"notification_targets/{uid}/items/{private_id}")
        other_target_ref = self.client.document(
            f"notification_targets/other-{uid}/items/{private_id}"
        )
        installation_ref = self.client.document(f"notification_installations/{uid}")
        other_installation_ref = self.client.document(
            f"notification_installations/other-{uid}"
        )
        self.addCleanup(target_ref.delete)
        self.addCleanup(other_target_ref.delete)
        self.addCleanup(installation_ref.delete)
        self.addCleanup(other_installation_ref.delete)
        target_ref.set({"title": "Private target"})
        other_target_ref.set({"title": "Another user's target"})
        installation_ref.set({"app_id": "noticeboardv2", "fcm_token": "own-token"})
        other_installation_ref.set({"app_id": "noticeboardv2", "fcm_token": "other-token"})

        self.assertEqual(requests.get(
            f"{self.rest_root}/notification_targets/{uid}/items/{private_id}",
            headers=headers, timeout=5,
        ).status_code, 200)
        self.assertEqual(requests.get(
            f"{self.rest_root}/notification_targets/other-{uid}/items/{private_id}",
            headers=headers, timeout=5,
        ).status_code, 403)
        self.assertEqual(requests.get(
            f"{self.rest_root}/notification_installations/{uid}",
            headers=headers, timeout=5,
        ).status_code, 200)
        self.assertEqual(requests.get(
            f"{self.rest_root}/notification_installations/other-{uid}",
            headers=headers, timeout=5,
        ).status_code, 403)

        public_ref = self.client.document(
            f"notification_history/noticeboardv2/items/{private_id}"
        )
        self.addCleanup(public_ref.delete)
        public_ref.set({"title": "Broadcast"})
        public_path = f"{self.rest_root}/notification_history/noticeboardv2/items/{private_id}"
        self.assertEqual(requests.get(public_path, headers=headers, timeout=5).status_code, 200)
        self.assertEqual(requests.patch(
            public_path, headers=headers,
            json={"fields": {"title": {"stringValue": "Client edit"}}}, timeout=5,
        ).status_code, 403)
        self.assertEqual(requests.post(
            f"{self.rest_root}/notification_history/noticeboardv2/items",
            headers=headers,
            json={"fields": {"title": {"stringValue": "Client create"}}}, timeout=5,
        ).status_code, 403)
        self.assertEqual(
            requests.post(
                f"{self.rest_root}/notification_installations",
                json={"fields": {"app_id": {"stringValue": "noticeboardv2"}}},
                timeout=5,
            ).status_code,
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

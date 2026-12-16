"""Laptop-side request construction and log-download protocol tests."""

import base64
import json
from datetime import datetime, timedelta, timezone
import io
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import remote_commands
import checker_status
import runtime_control
from google.api_core.exceptions import FailedPrecondition


class Snapshot:
    def __init__(self, data, version=0):
        self.data = dict(data)
        self.update_time = version
        self.exists = True

    def to_dict(self):
        return dict(self.data)


class ChunkDocument:
    def __init__(self, data):
        self.data = dict(data)
        self.version = 0

    def get(self, **_kwargs):
        return Snapshot(self.data, self.version)

    def set(self, fields, merge=False, **_kwargs):
        self.version += 1
        if merge:
            self.data.update(fields)
        else:
            self.data = dict(fields)

    def update(self, fields, **_kwargs):
        self.set(fields, merge=True)


class ChunkCollection:
    def __init__(self, chunks=None):
        self.documents = {
            name: ChunkDocument(value) for name, value in (chunks or {}).items()
        }

    def document(self, name):
        return self.documents.setdefault(name, ChunkDocument({}))


class Mailbox:
    id = "test-mailbox"

    def __init__(self, previous=None, reply=None, chunks=None):
        self.data = previous or {"state": "idle"}
        self.reply = reply or {}
        self.chunks = ChunkCollection(chunks)
        self.request = None
        self.updates = []
        self.version = 0

    def get(self, **_kwargs):
        return Snapshot(self.data, self.version)

    def set(self, data, **_kwargs):
        self.version += 1
        self.request = dict(data)
        self.data = {**data, "state": "complete", "result": self.reply}

    def update(self, fields, **_kwargs):
        self.version += 1
        self.updates.append(dict(fields))
        if fields.get("state") == "pending":
            self.request = {}
            for name, value in fields.items():
                if value is checker_status.DELETE_FIELD:
                    self.data.pop(name, None)
                else:
                    self.request[name] = value
                    self.data[name] = value
            self.data.update(state="complete", result=self.reply)
        else:
            self.data.update(fields)

    def collection(self, _name):
        return self.chunks


class PowerSnapshot:
    def __init__(self, reference):
        self.data = dict(reference.data or {})
        self.update_time = reference.version
        self.read_time = reference.read_time
        self.exists = reference.data is not None

    def to_dict(self):
        return dict(self.data)


class PowerReference:
    def __init__(self, data=None):
        self.data = None if data is None else dict(data)
        self.version = 0
        self.read_time = datetime.now(timezone.utc)
        self.updates = []

    def get(self, **_kwargs):
        return PowerSnapshot(self)

    def update(self, fields, option=None, **_kwargs):
        if option != {"last_update_time": self.version}:
            raise FailedPrecondition("Power settings changed")
        self.updates.append(dict(fields))
        self.data.update(fields)
        self.version += 1
        self._reply_to_status(fields)

    def create(self, fields, **_kwargs):
        if self.data is not None:
            raise FailedPrecondition("Power document already exists")
        self.data = dict(fields)
        self.version += 1
        self._reply_to_status(fields)

    def _reply_to_status(self, fields):
        request_id = fields.get("status_request_id")
        if not request_id:
            return
        data = self.data or {}
        config = runtime_control.normalize_service_config(data)
        response = {
            "desired_state": data.get("desired_state", "active"),
            "applied_state": data.get("applied_state", "active"),
            "resume_at": data.get("resume_at"),
            "power_resume_after_seconds": data.get("power_resume_after_seconds"),
            "modules": config["modules"],
            "cadences": config["cadences"],
            "module_resume_at": data.get("module_resume_at", {}),
            "module_resume_after_seconds": data.get("module_resume_after_seconds", {}),
            "request_id": data.get("request_id"),
            "applied_request_id": data.get("applied_request_id"),
        }
        self.data.update(status_response_request_id=request_id,
                         status_responded_at=datetime.now(timezone.utc),
                         status_response=response)
        self.version += 1


class FakeMailboxClient:
    def write_option(self, **kwargs):
        return kwargs


def arguments(**overrides):
    values = {
        "restart_worker": False,
        "logs": None,
        "stats": False,
        "defaults": False,
        "feed": None,
        "interval_command": None,
        "control_command": None,
        "output": None,
    }
    values.update(overrides)
    return SimpleNamespace(**values)


class RemoteCommandTests(unittest.TestCase):
    def run_expired_log_cleanup(self, before_commit=None, should_continue=None):
        mailbox = Mailbox(previous={
            "state": "complete", "request_id": "old-export",
            "chunks_available": True,
            "completed_at": datetime.now(timezone.utc) - timedelta(days=2),
            "result": {"chunks": 1},
        }, chunks={"0000": {"data": "old-export-data"}})

        class Batch:
            def __init__(self):
                self.writes = []

            def update(self, reference, fields, option):
                self.writes.append((reference, fields, option))

            def commit(self, **_kwargs):
                if before_commit:
                    before_commit(mailbox)
                if any(reference.version != option.get("last_update_time")
                       for reference, _fields, option in self.writes):
                    raise FailedPrecondition("Log export was replaced")
                for reference, fields, _option in self.writes:
                    reference.update(fields)

        class CleanupClient(FakeMailboxClient):
            def batch(self):
                return Batch()

        with patch("checker_status.mailbox_ref", return_value=mailbox):
            return_value = runtime_control.cleanup_exports(
                CleanupClient(), should_continue=should_continue,
            )
        return mailbox, return_value

    def test_expired_log_cleanup_clears_chunks_atomically(self):
        mailbox, _result = self.run_expired_log_cleanup()
        self.assertEqual(mailbox.chunks.document("0000").data["data"], "")
        self.assertFalse(mailbox.data["chunks_available"])

    def test_expired_log_cleanup_preserves_newer_export_that_reuses_chunks(self):
        def replace_export(mailbox):
            mailbox.set({
                "request_id": "new-export", "state": "complete",
                "chunks_available": True,
            })
            mailbox.chunks.document("0000").set({"data": "new-export-data"})

        mailbox, _result = self.run_expired_log_cleanup(replace_export)
        self.assertEqual(mailbox.data["request_id"], "new-export")
        self.assertTrue(mailbox.data["chunks_available"])
        self.assertEqual(mailbox.chunks.document("0000").data["data"], "new-export-data")

    def test_expired_log_cleanup_aborts_before_batch_commit_when_power_turns_off(self):
        checks = [True, True, False]

        def active_until_commit():
            return checks.pop(0) if checks else False

        mailbox, result = self.run_expired_log_cleanup(should_continue=active_until_commit)
        self.assertIsNone(result)
        self.assertTrue(mailbox.data["chunks_available"])
        self.assertEqual(mailbox.chunks.document("0000").data["data"], "old-export-data")

    def test_interval_command_accepts_short_names_and_clears_overrides(self):
        self.assertEqual(checker_status.parse_interval_command([]), {"mode": "show"})
        self.assertEqual(checker_status.parse_interval_command(["5"]), {
            "mode": "set", "interval": 5, "feed_intervals": {},
        })
        self.assertEqual(checker_status.parse_interval_command(["placement_company", "60"]), {
            "mode": "set", "interval": None, "feed_intervals": {"placement_company": 60},
        })
        self.assertEqual(checker_status.parse_interval_command(["placement", "60"]), {
            "mode": "set", "interval": None, "feed_intervals": {"placement_company": 60},
        })
        self.assertEqual(checker_status.parse_interval_command(["internship", "default"]), {
            "mode": "set", "interval": None, "feed_intervals": {"internship_company": None},
        })
        self.assertEqual(checker_status.parse_interval_command(["internship_company", "600"]), {
            "mode": "set", "interval": None, "feed_intervals": {"internship_company": 600},
        })
        self.assertEqual(checker_status.parse_interval_command([
            "5", "notices", "300", "placement", "60", "internship", "default",
        ]), {
            "mode": "set", "interval": 5,
            "feed_intervals": {
                "notices": 300, "placement_company": 60, "internship_company": None,
            },
        })
        for values in (["unknown", "30"], ["notices", "0"], ["placement", "1801"], ["5", "10"]):
            with self.subTest(values=values), self.assertRaises(ValueError):
                checker_status.parse_interval_command(values)

    def test_interval_flag_routes_to_existing_remote_settings(self):
        with patch.object(checker_status, "mailbox", return_value=(object(), object())), \
                patch.object(checker_status, "remote_mailbox_policy", return_value=(True, 15, None)), \
                patch("remote_commands.execute", return_value=0) as execute, \
                patch("sys.argv", ["checker_status.py", "--key", "unused.json",
                                    "--interval", "placement", "60", "--feed", "notices=off"]):
            self.assertEqual(checker_status.main(), 0)
        args = execute.call_args.args[1]
        self.assertEqual(args.interval_command, {
            "mode": "set", "interval": None, "feed_intervals": {"placement_company": 60},
        })
        self.assertEqual(args.feed, ["notices=off"])

    def test_interval_flag_sets_default_and_accepts_feed_switches(self):
        with patch.object(checker_status, "mailbox", return_value=(object(), object())), \
                patch.object(checker_status, "remote_mailbox_policy", return_value=(True, 15, None)), \
                patch("remote_commands.execute", return_value=0) as execute, \
                patch("sys.argv", ["checker_status.py", "--key", "unused.json",
                                    "--interval", "30", "--feed", "notices=off"]):
            self.assertEqual(checker_status.main(), 0)
        args = execute.call_args.args[1]
        self.assertEqual(args.interval_command, {
            "mode": "set", "interval": 30, "feed_intervals": {},
        })
        self.assertEqual(args.feed, ["notices=off"])

    def test_status_timeout_message_uses_extended_mailbox_wait(self):
        class EmptyStatusRef:
            def get(self, **_kwargs):
                return SimpleNamespace(to_dict=lambda: {}, exists=False)

            def create(self, *_args, **_kwargs):
                pass

        client = SimpleNamespace(write_option=lambda **options: options)
        ref = EmptyStatusRef()
        with (
            patch.object(checker_status, "mailbox", return_value=(client, ref)),
            patch.object(checker_status, "mailbox_ref", return_value=ref),
            patch.object(checker_status, "remote_mailbox_policy", return_value=(True, 3600, None)),
            patch.object(checker_status.time, "monotonic", side_effect=[0, 3630]),
            patch.object(sys, "argv", ["checker_status.py", "--key", "unused.json", "--version"]),
            patch("sys.stderr", new_callable=io.StringIO) as stderr,
        ):
            with self.assertRaises(SystemExit) as raised:
                checker_status.main()
        self.assertEqual(raised.exception.code, 1)
        self.assertIn("No reply within 3630s", stderr.getvalue())

    def test_power_cadence_and_module_commands_validate_seconds(self):
        self.assertEqual(checker_status.parse_control_command("power", ["off"], 604800), {
            "kind": "power", "action": "off", "duration_seconds": 604800,
        })
        self.assertEqual(checker_status.parse_control_command("cadence", ["heartbeat", "600"]), {
            "kind": "cadence", "action": "set", "name": "heartbeat", "seconds": 600,
        })
        self.assertEqual(checker_status.parse_control_command("module", ["app-versions", "off"], 432000), {
            "kind": "module", "name": "app_versions", "action": "off",
            "duration_seconds": 432000,
        })
        for command, values, duration in (
            ("power", ["off"], 14),
            ("cadence", ["power-mailbox", "14"], None),
            ("cadence", ["app-versions", "299"], None),
            ("cadence", ["checker-updates", "86401"], None),
            ("module", ["heartbeat", "on"], 300),
            ("module", ["unknown", "off"], None),
        ):
            with self.subTest(command=command, values=values), self.assertRaises(ValueError):
                checker_status.parse_control_command(command, values, duration)

    def test_positional_control_syntax_is_rejected(self):
        for command in (("interval", "5"), ("power", "status"),
                        ("module", "heartbeat", "off"), ("cadence", "heartbeat", "60")):
            with self.subTest(command=command), \
                    patch("sys.argv", ["checker_status.py", "--key", "unused.json", *command]), \
                    patch("sys.stderr", new_callable=io.StringIO):
                with self.assertRaises(SystemExit) as raised:
                    checker_status.main()
                self.assertEqual(raised.exception.code, 2)

    def test_power_flag_routes_to_control_mailbox_request(self):
        with patch.object(checker_status, "mailbox", return_value=(object(), object())), \
                patch("remote_commands.execute", return_value=0) as execute, \
                patch("sys.argv", ["checker_status.py", "--key", "unused.json",
                                    "--power", "off", "--for", "604800"]):
            self.assertEqual(checker_status.main(), 0)
        self.assertEqual(execute.call_args.args[1].control_command, {
            "kind": "power", "action": "off", "duration_seconds": 604800,
        })

    def test_control_status_flag_asks_supervisor_and_displays_its_reply(self):
        ref = PowerReference({"desired_state": "paused", "applied_state": "paused"})
        original_update = ref.update

        def supervisor_reply(fields, **kwargs):
            original_update(fields, **kwargs)
            if "status_request_id" in fields:
                request_id = fields["status_request_id"]
                ref.data.update(
                    status_response_request_id=request_id,
                    status_response={
                        "desired_state": "paused", "applied_state": "paused",
                        "modules": {
                            "mailboxes": True, "heartbeat": False,
                            "app_versions": True, "checker_updates": True,
                        },
                        "cadences": {
                            "power_mailbox": 60, "mailboxes": 15, "heartbeat": 120,
                            "app_versions": 300, "checker_updates": 3600,
                        },
                        "module_resume_at": {},
                    },
                )

        ref.update = supervisor_reply
        with patch("checker_status.mailbox_ref", return_value=ref), \
                patch("sys.stdout", new_callable=io.StringIO) as output:
            self.assertEqual(remote_commands.execute_control(FakeMailboxClient(), {
                "kind": "power", "action": "status",
            }), 0)
        self.assertIn("Home Lab: paused (currently applied: paused)", output.getvalue())
        self.assertIn("Heartbeat: off", output.getvalue())
        self.assertTrue(ref.data["status_request_id"])

    def test_flag_command_forms_route_to_control_requests(self):
        cases = (
            (["--power"], {"kind": "power", "action": "status"}),
            (["--module"], {"kind": "module", "action": "list"}),
            (["--cadence"], {"kind": "cadence", "action": "list"}),
            (["--power", "off"], {"kind": "power", "action": "off", "duration_seconds": None}),
            (["--module", "heartbeat", "off"], {
                "kind": "module", "name": "heartbeat", "action": "off", "duration_seconds": None,
            }),
            (["--cadence", "heartbeat", "600"], {
                "kind": "cadence", "action": "set", "name": "heartbeat", "seconds": 600,
            }),
        )
        for arguments, expected in cases:
            with self.subTest(arguments=arguments), \
                    patch.object(checker_status, "mailbox", return_value=(object(), object())), \
                    patch("remote_commands.execute", return_value=0) as execute, \
                    patch("sys.argv", ["checker_status.py", "--key", "unused.json", *arguments]):
                self.assertEqual(checker_status.main(), 0)
                self.assertEqual(execute.call_args.args[1].control_command, expected)

    def test_power_pause_request_and_newer_resume_replace_unapplied_request(self):
        ref = PowerReference()
        client = FakeMailboxClient()
        with patch("checker_status.mailbox_ref", return_value=ref), patch("sys.stdout", new_callable=io.StringIO):
            self.assertEqual(remote_commands.execute_control(client, {
                "kind": "power", "action": "off", "duration_seconds": 604800,
            }), 0)
            off_request_id = ref.data["request_id"]
            self.assertEqual(ref.data["desired_state"], "paused")
            self.assertEqual(ref.data["power_resume_after_seconds"], 604800)
            self.assertEqual(remote_commands.execute_control(client, {
                "kind": "power", "action": "on",
            }), 0)
        self.assertNotEqual(ref.data["request_id"], off_request_id)
        self.assertEqual(ref.data["desired_state"], "active")
        self.assertIsNone(ref.data["power_resume_after_seconds"])
        self.assertTrue(ref.data["forced_resume_cleanup_pending"])

    def test_timed_module_and_cadence_requests_use_supervisor_power_document(self):
        ref = PowerReference()
        client = FakeMailboxClient()
        with patch("checker_status.mailbox_ref", return_value=ref), patch("sys.stdout", new_callable=io.StringIO):
            remote_commands.execute_control(client, {
                "kind": "module", "name": "heartbeat", "action": "off",
                "duration_seconds": 432000,
            })
            self.assertFalse(ref.data["modules"]["heartbeat"])
            self.assertEqual(ref.data["module_resume_after_seconds"]["heartbeat"], 432000)
            remote_commands.execute_control(client, {
                "kind": "cadence", "action": "set", "name": "app_versions", "seconds": 3600,
            })
        self.assertEqual(ref.data["cadences"]["app_versions"], 3600)

    def test_module_command_uses_firestore_time_when_merging_future_timers(self):
        server_now = datetime(2026, 12, 7, 10, 0, tzinfo=timezone.utc)
        heartbeat_resume = server_now + timedelta(hours=1)
        ref = PowerReference({
            "modules": {"heartbeat": False, "app_versions": True},
            "module_resume_at": {"heartbeat": heartbeat_resume},
        })
        ref.read_time = server_now
        with patch.object(runtime_control.time, "time",
                          return_value=(server_now + timedelta(hours=2)).timestamp()), \
                patch("checker_status.mailbox_ref", return_value=ref), \
                patch("sys.stdout", new_callable=io.StringIO):
            remote_commands.execute_control(FakeMailboxClient(), {
                "kind": "module", "name": "app_versions", "action": "off",
                "duration_seconds": 432000,
            })
        self.assertFalse(ref.data["modules"]["heartbeat"])
        self.assertFalse(ref.data["modules"]["app_versions"])
        self.assertEqual(ref.data["module_resume_at"]["heartbeat"], heartbeat_resume)

    def test_power_mailbox_change_eta_uses_current_cadence(self):
        ref = PowerReference({"cadences": {"power_mailbox": 3600}})
        with patch("checker_status.mailbox_ref", return_value=ref), \
                patch("sys.stdout", new_callable=io.StringIO) as output:
            self.assertEqual(remote_commands.execute_control(FakeMailboxClient(), {
                "kind": "cadence", "action": "set", "name": "power_mailbox", "seconds": 15,
            }), 0)
        self.assertEqual(ref.data["cadences"]["power_mailbox"], 15)
        self.assertIn("Supervisor checks within 3600 sec (1 hour)", output.getvalue())

    def test_power_status_shows_cadences_and_module_switches(self):
        ref = PowerReference({
            "desired_state": "paused", "applied_state": "paused",
            "resume_at": datetime(2026, 12, 14, tzinfo=timezone.utc),
            "cadences": {"power_mailbox": 60, "heartbeat": 120},
            "modules": {"mailboxes": True, "heartbeat": False},
        })
        with patch("checker_status.mailbox_ref", return_value=ref), patch(
                "sys.stdout", new_callable=io.StringIO) as output:
            self.assertEqual(remote_commands.execute_control(FakeMailboxClient(), {
                "kind": "power", "action": "status",
            }), 0)
        self.assertIn("Home Lab: paused", output.getvalue())
        self.assertIn("Power mailbox check: 60 sec (1 min)", output.getvalue())
        self.assertIn("Heartbeat: off", output.getvalue())
        self.assertIn("Heartbeat: 120 sec (2 min)", output.getvalue())

    def test_power_status_json_preserves_applied_pending_and_resume_fields(self):
        resume = datetime.now(timezone.utc) + timedelta(days=1)
        ref = PowerReference({
            "desired_state": "paused", "applied_state": "active",
            "request_id": "control-new", "applied_request_id": "control-old",
            "last_control": {"kind": "power", "action": "off", "duration_seconds": 300},
            "power_resume_after_seconds": 300,
            "modules": {"heartbeat": False},
            "module_resume_at": {"heartbeat": resume},
        })
        with patch("checker_status.mailbox_ref", return_value=ref), patch(
                "sys.stdout", new_callable=io.StringIO) as output:
            self.assertEqual(remote_commands.execute_control(
                FakeMailboxClient(), {"kind": "power", "action": "status"}, "json",
            ), 0)

        payload = json.loads(output.getvalue())
        self.assertEqual(payload["schema_version"], 1)
        self.assertEqual(payload["desired_state"], "paused")
        self.assertEqual(payload["applied_state"], "active")
        self.assertTrue(payload["pending"])
        self.assertEqual(payload["pending_command"]["duration_seconds"], 300)
        self.assertEqual(payload["power"]["resume_after_apply_seconds"], 300)
        self.assertFalse(payload["modules"]["heartbeat"]["enabled"])
        self.assertEqual(
            payload["modules"]["heartbeat"]["resume_at"],
            resume.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
        )
        self.assertEqual(payload["cadences_seconds"]["power_mailbox"], 60)
        self.assertIsNotNone(payload["observed_at"])

    def test_normal_remote_commands_are_rejected_when_power_or_mailboxes_are_off(self):
        for data, expected in (
            ({"desired_state": "paused", "applied_state": "paused"}, False),
            ({"desired_state": "active", "applied_state": "active",
              "modules": {"mailboxes": False}}, False),
            ({"desired_state": "active", "applied_state": "active",
              "modules": {"mailboxes": True}}, True),
        ):
            with self.subTest(data=data), patch(
                    "checker_status.mailbox_ref", return_value=PowerReference(data)):
                enabled, _cadence, _reason = checker_status.remote_mailbox_policy(object())
                self.assertEqual(enabled, expected)

    def test_mailboxes_module_can_be_reenabled_via_power_mailbox_when_off(self):
        ref = PowerReference({
            "desired_state": "active", "applied_state": "active",
            "modules": {"mailboxes": False},
        })
        with patch("checker_status.mailbox", return_value=(FakeMailboxClient(), object())), \
                patch("checker_status.remote_mailbox_policy",
                      side_effect=AssertionError("normal mailbox gate should be bypassed")), \
                patch("checker_status.mailbox_ref", return_value=ref), \
                patch("sys.argv", ["checker_status.py", "--key", "unused.json",
                                    "--module", "mailboxes", "on"]), \
                patch("sys.stdout", new_callable=io.StringIO):
            self.assertEqual(checker_status.main(), 0)
        self.assertTrue(ref.data["modules"]["mailboxes"])
        self.assertEqual(ref.data["last_control"], {
            "kind": "module", "action": "on", "target": "mailboxes",
        })

    def test_normal_remote_commands_fail_closed_when_power_state_cannot_be_read(self):
        with patch("checker_status.mailbox_ref", side_effect=OSError("offline")):
            enabled, cadence, reason = checker_status.remote_mailbox_policy(object())
        self.assertFalse(enabled)
        self.assertEqual(cadence, 15)
        self.assertIn("Firestore", reason)

    def test_mailbox_gate_uses_firestore_time_for_timed_module_switches(self):
        server_now = datetime(2026, 12, 7, 10, 0, tzinfo=timezone.utc)
        ref = PowerReference({
            "desired_state": "active", "applied_state": "active",
            "modules": {"mailboxes": False},
            "module_resume_at": {"mailboxes": server_now + timedelta(hours=1)},
        })
        ref.read_time = server_now
        with patch("checker_status.mailbox_ref", return_value=ref), \
                patch.object(checker_status.time, "time",
                             return_value=(server_now + timedelta(hours=2)).timestamp()):
            enabled, _cadence, _reason = checker_status.remote_mailbox_policy(object())
        self.assertFalse(enabled)

    def test_control_status_lists_cadences_and_modules_without_waiting_for_worker(self):
        ref = PowerReference({
            "desired_state": "active", "applied_state": "active",
            "status_response_request_id": "old-status-request",
            "status_responded_at": datetime.now(timezone.utc),
            "status_response": {"desired_state": "paused"},
        })
        with patch("checker_status.mailbox_ref", return_value=ref), patch(
                "sys.stdout", new_callable=io.StringIO) as output:
            self.assertEqual(remote_commands.execute_control(FakeMailboxClient(), {
                "kind": "cadence", "action": "list",
            }), 0)
        request = next(update for update in ref.updates if "status_request_id" in update)
        self.assertIsNone(request["status_response_request_id"])
        self.assertIsNone(request["status_responded_at"])
        self.assertIsNone(request["status_response"])
        self.assertIn("Power mailbox check: 60 sec (1 min)", output.getvalue())
        self.assertIn("App version checks: 300 sec (5 min)", output.getvalue())
        self.assertIn("Checker updates: 3600 sec (1 hour)", output.getvalue())

    def test_new_power_command_overwrites_unapplied_control_request(self):
        ref = PowerReference()
        client = FakeMailboxClient()
        with patch("checker_status.mailbox_ref", return_value=ref), patch("sys.stdout", new_callable=io.StringIO):
            self.assertEqual(remote_commands.execute_control(client, {
                "kind": "power", "action": "off", "duration_seconds": 604800,
            }), 0)
            pending_id = ref.data["request_id"]
            self.assertEqual(remote_commands.execute_control(client, {
                "kind": "power", "action": "on",
            }), 0)
        self.assertNotEqual(ref.data["request_id"], pending_id)
        self.assertEqual(ref.data["desired_state"], "active")
        self.assertIsNone(ref.data["resume_at"])
        self.assertTrue(ref.data["forced_resume_cleanup_pending"])

    def test_interval_query_uses_read_only_stats_mailbox_and_formats_only_intervals(self):
        mailbox = Mailbox(reply={"settings": {
            "interval": 5,
            "feeds": {"notices": True, "placement_company": False},
            "feed_intervals": {"placement_company": 60},
        }})
        with patch("checker_status.mailbox_ref", return_value=mailbox), patch(
                "sys.stdout", new_callable=io.StringIO) as output:
            self.assertEqual(remote_commands.execute(FakeMailboxClient(), arguments(
                interval_command={"mode": "show"},
            )), 0)
        self.assertEqual(mailbox.request["action"], "stats")
        self.assertIn("Default interval: 5 seconds", output.getvalue())
        self.assertIn("Placement: 60 seconds (override; paused)", output.getvalue())
        self.assertIn("Internship: 5 seconds (default; enabled)", output.getvalue())
        self.assertNotIn("statistics", output.getvalue())

    def test_interval_set_uses_settings_mailbox_and_prints_effective_values(self):
        mailbox = Mailbox(reply={
            "interval": 10,
            "feeds": {"notices": True},
            "feed_intervals": {"placement_company": 60},
        })
        args = arguments(
            interval_command={"mode": "set", "interval": 10, "feed_intervals": {}},
        )
        client = FakeMailboxClient()
        with patch("checker_status.mailbox_ref", return_value=mailbox) as mailbox_ref, patch(
                "sys.stdout", new_callable=io.StringIO) as output:
            self.assertEqual(remote_commands.execute(client, args), 0)
        mailbox_ref.assert_called_once_with(client, "settings")
        self.assertEqual(mailbox.request["action"], "settings")
        self.assertEqual(mailbox.request["interval"], 10)
        self.assertIn("Default interval: 10 seconds", output.getvalue())

    def test_switch_and_reset_writes_use_settings_mailbox(self):
        for args in (
            arguments(feed=["notices=off"]),
            arguments(defaults=True),
        ):
            with self.subTest(args=args):
                mailbox = Mailbox(reply={"interval": 5, "feeds": {"notices": False}})
                client = FakeMailboxClient()
                with patch("checker_status.mailbox_ref", return_value=mailbox) as mailbox_ref, \
                        patch("sys.stdout", new_callable=io.StringIO):
                    self.assertEqual(remote_commands.execute(client, args), 0)
                mailbox_ref.assert_called_once_with(client, "settings")

    def test_consecutive_settings_requests_clear_old_mailbox_fields(self):
        mailbox = Mailbox(previous={
            "request_id": "old-request",
            "state": "complete",
            "action": "settings",
            "reset": True,
            "interval": 60,
            "feeds": {"internship_company": True},
            "feed_intervals": {"placement_company": 300, "internship_company": 600},
            "future_mailbox_field": "old value",
            "result": {"interval": 60},
        })
        client = FakeMailboxClient()
        with patch("checker_status.mailbox_ref", return_value=mailbox), \
                patch("sys.stdout", new_callable=io.StringIO):
            self.assertEqual(remote_commands.execute(client, arguments(defaults=True)), 0)

        self.assertTrue(mailbox.request["reset"])
        self.assertNotIn("interval", mailbox.request)
        self.assertNotIn("feeds", mailbox.request)
        self.assertNotIn("feed_intervals", mailbox.request)
        self.assertNotIn("future_mailbox_field", mailbox.data)
        self.assertNotIn("interval", mailbox.data)
        self.assertNotIn("feed_intervals", mailbox.data)

        mailbox.reply = {"interval": 60, "feeds": {},
                         "feed_intervals": {"placement_company": 300}}
        args = arguments(interval_command={
            "mode": "set", "interval": None,
            "feed_intervals": {"placement_company": 300},
        })
        with patch("checker_status.mailbox_ref", return_value=mailbox), \
                patch("sys.stdout", new_callable=io.StringIO):
            self.assertEqual(remote_commands.execute(client, args), 0)

        self.assertEqual(mailbox.request["feed_intervals"], {"placement_company": 300})
        self.assertNotIn("reset", mailbox.request)
        self.assertNotIn("interval", mailbox.request)
        self.assertNotIn("feeds", mailbox.request)

    def execute(self, mailbox, args, before_cleanup=None):
        class Batch:
            def __init__(self):
                self.writes = []

            def update(self, ref, fields, option):
                self.writes.append((ref, fields, option))

            def commit(self, **kwargs):
                if before_cleanup:
                    before_cleanup()
                if any(ref.version != option for ref, _, option in self.writes):
                    raise FailedPrecondition("Export replaced")
                for ref, fields, _ in self.writes:
                    ref.update(fields)

        client = SimpleNamespace(batch=Batch, write_option=lambda last_update_time: last_update_time)
        with patch("checker_status.mailbox_ref", return_value=mailbox), patch(
            "sys.stdout", new_callable=io.StringIO,
        ):
            return remote_commands.execute(client, args)

    def test_settings_request_includes_interval_and_every_feed_switch(self):
        mailbox = Mailbox(reply={"interval": 15})

        self.assertEqual(self.execute(mailbox, arguments(
            interval_command={"mode": "set", "interval": 15, "feed_intervals": {}},
            feed=["notices=off", "placement_company=on", "internship_company=off"],
        )), 0)

        self.assertEqual(mailbox.request["action"], "settings")
        self.assertEqual(mailbox.request["interval"], 15)
        self.assertEqual(mailbox.request["feeds"], {
            "notices": False,
            "placement_company": True,
            "internship_company": False,
        })

    def test_feed_switch_accepts_placement_alias_and_canonical_name(self):
        for feed_name in ("placement", "placement_company"):
            with self.subTest(feed_name=feed_name):
                mailbox = Mailbox(reply={
                    "interval": 5,
                    "feeds": {"placement_company": False},
                })
                with patch("checker_status.mailbox_ref", return_value=mailbox), \
                        patch("sys.stdout", new_callable=io.StringIO):
                    self.assertEqual(remote_commands.execute(
                        FakeMailboxClient(), arguments(feed=[f"{feed_name}=off"])
                    ), 0)
                self.assertEqual(mailbox.request["feeds"], {"placement_company": False})

    def test_feed_switch_accepts_internship_alias_and_canonical_name(self):
        for feed_name in ("internship", "internship_company"):
            with self.subTest(feed_name=feed_name):
                mailbox = Mailbox(reply={
                    "interval": 5,
                    "feeds": {"internship_company": False},
                })
                with patch("checker_status.mailbox_ref", return_value=mailbox), \
                        patch("sys.stdout", new_callable=io.StringIO):
                    self.assertEqual(remote_commands.execute(
                        FakeMailboxClient(), arguments(feed=[f"{feed_name}=off"])
                    ), 0)
                self.assertEqual(mailbox.request["feeds"], {"internship_company": False})

    def test_settings_request_includes_per_feed_overrides_and_default_clears(self):
        mailbox = Mailbox(reply={
            "interval": 5,
            "feed_intervals": {"notices": 300, "internship_company": 1800},
        })
        args = arguments(interval_command={
            "mode": "set",
            "interval": None,
            "feed_intervals": {"notices": 300, "placement_company": None, "internship_company": 1800},
        })
        self.assertEqual(self.execute(mailbox, args), 0)
        self.assertEqual(mailbox.request["feed_intervals"], {
            "notices": 300, "placement_company": None, "internship_company": 1800,
        })

    def test_older_home_lab_reply_does_not_claim_per_feed_override_succeeded(self):
        mailbox = Mailbox(reply={"interval": 5, "feeds": {"notices": True}})
        with self.assertRaisesRegex(ValueError, "older Checker"):
            self.execute(mailbox, arguments(interval_command={
                "mode": "set", "interval": None,
                "feed_intervals": {"placement_company": 60},
            }))

    def test_older_home_lab_reply_does_not_claim_per_feed_default_was_cleared(self):
        mailbox = Mailbox(reply={"interval": 5, "feeds": {"notices": True}})
        with self.assertRaisesRegex(ValueError, "older Checker"):
            self.execute(mailbox, arguments(interval_command={
                "mode": "set", "interval": None,
                "feed_intervals": {"placement_company": None},
            }))

    def test_stats_and_worker_restart_use_their_named_mailboxes(self):
        stats = Mailbox(reply={"runtime": {"runtime_version": "v1.1.11"}})
        worker = Mailbox(reply={"message": "Worker restart queued"})
        with patch("checker_status.mailbox_ref", side_effect=lambda _client, name: {
            "stats": stats,
            "worker": worker,
        }[name]), patch("sys.stdout", new_callable=io.StringIO):
            self.assertEqual(remote_commands.execute(FakeMailboxClient(), arguments(stats=True)), 0)
            self.assertEqual(remote_commands.execute(FakeMailboxClient(), arguments(restart_worker=True)), 0)

        self.assertEqual(stats.request["action"], "stats")
        self.assertEqual(worker.request["action"], "restart_worker")

    def test_log_export_is_saved_then_firestore_chunk_is_cleared(self):
        encoded = base64.b64encode(b"test archive bytes").decode("ascii")
        mailbox = Mailbox(
            reply={"chunks": 1, "format": "zip/base64", "range": "recent"},
            chunks={"0000": {"data": encoded}},
        )
        with tempfile.TemporaryDirectory() as directory, patch(
            "sys.stdout", new_callable=io.StringIO,
        ):
            destination = Path(directory) / "checker-logs.zip"
            self.assertEqual(self.execute(mailbox, arguments(
                logs="recent", output=str(destination),
            )), 0)
            self.assertEqual(destination.read_bytes(), b"test archive bytes")

        self.assertEqual(mailbox.request["action"], "logs")
        self.assertFalse(mailbox.chunks.document("0000").data["data"])
        self.assertEqual(mailbox.updates[-1]["chunks_available"], False)

    def test_log_cleanup_cannot_clear_a_newer_export(self):
        encoded = base64.b64encode(b"old archive").decode()
        mailbox = Mailbox(reply={"chunks": 1}, chunks={"0000": {"data": encoded}})

        def replacement():
            mailbox.set({"request_id": "new-request", "chunks_available": True})
            mailbox.chunks.document("0000").set({"data": "new-export"})

        with tempfile.TemporaryDirectory() as directory:
            destination = Path(directory) / "old.zip"
            self.assertEqual(self.execute(mailbox, arguments(logs="recent", output=str(destination)),
                                          before_cleanup=replacement), 0)
            self.assertEqual(destination.read_bytes(), b"old archive")
        self.assertEqual(mailbox.data["request_id"], "new-request")
        self.assertTrue(mailbox.data["chunks_available"])
        self.assertEqual(mailbox.chunks.document("0000").data["data"], "new-export")

    def test_failed_command_reply_is_reported_and_busy_mailbox_is_not_replaced(self):
        failed = Mailbox(previous={"state": "idle"})
        failed.update = lambda request, **_kwargs: setattr(
            failed, "data", {**failed.data, **request, "state": "failed", "error": "service unavailable"}
        )
        with patch("checker_status.mailbox_ref", return_value=failed), patch(
            "sys.stdout", new_callable=io.StringIO,
        ):
            with self.assertRaisesRegex(ValueError, "service unavailable"):
                remote_commands.execute(FakeMailboxClient(), arguments(stats=True))

        busy = Mailbox(previous={
            "state": "running", "requested_at": datetime.now(timezone.utc),
        })
        with patch("checker_status.mailbox_ref", return_value=busy):
            with self.assertRaisesRegex(ValueError, "already busy"):
                remote_commands.execute(FakeMailboxClient(), arguments(stats=True))
        self.assertIsNone(busy.request)

    def test_remote_submission_does_not_overwrite_a_newer_mailbox_request(self):
        class RacingMailbox(Mailbox):
            def update(self, fields, **_kwargs):
                self.version += 1
                raise FailedPrecondition("A newer request won")

        mailbox = RacingMailbox(previous={"state": "idle"})
        with patch("checker_status.mailbox_ref", return_value=mailbox):
            with self.assertRaisesRegex(ValueError, "newer settings request"):
                remote_commands.execute(FakeMailboxClient(), arguments(interval_command={
                    "mode": "set", "interval": 30, "feed_intervals": {},
                }))

    def test_running_mailbox_respects_server_command_lease_before_replacement(self):
        now = datetime.now(timezone.utc)
        mailbox = Mailbox(previous={
            "state": "running", "request_id": "long-running",
            "requested_at": now - timedelta(minutes=10),
            "started_at": now - timedelta(minutes=5),
        })
        with patch("checker_status.mailbox_ref", return_value=mailbox):
            with self.assertRaisesRegex(ValueError, "already busy"):
                remote_commands.execute(FakeMailboxClient(), arguments(
                    stats=True, mailbox_timeout_seconds=45,
                ))
        self.assertIsNone(mailbox.request)



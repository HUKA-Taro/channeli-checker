"""Supervisor power control stays usable while the worker is paused."""

from datetime import datetime, timedelta, timezone
import tempfile
import logging
import threading
import unittest
import time
from pathlib import Path
from unittest.mock import patch

import checker_status
import runtime_control
import runtime_supervisor


class PowerSnapshot:
    def __init__(self, reference):
        self.data = dict(reference.data or {})
        self.exists = reference.data is not None
        self.update_time = reference.version
        self.read_time = reference.read_time

    def to_dict(self):
        return dict(self.data)


class PowerReference:
    def __init__(self, data=None, read_time=None):
        self.data = None if data is None else dict(data)
        self.version = 0
        self.read_time = read_time or datetime.now(timezone.utc)
        self.get_calls = 0

    def get(self, **_kwargs):
        self.get_calls += 1
        return PowerSnapshot(self)

    def update(self, fields, option=None, **_kwargs):
        if option != {"last_update_time": self.version}:
            from google.api_core.exceptions import FailedPrecondition
            raise FailedPrecondition("Power document changed")
        self.data.update(fields)
        self.version += 1


class PowerClient:
    def write_option(self, **values):
        return values


class PowerControlTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.runtime_patch = patch.object(runtime_control, "RUNTIME", Path(self.temp.name))
        self.runtime_patch.start()
        self.addCleanup(self.runtime_patch.stop)
        self.addCleanup(self.temp.cleanup)
        self.client = PowerClient()
        self.ref = PowerReference()
        self.mailbox = patch.object(checker_status, "mailbox", return_value=(self.client, object()))
        self.mailbox_ref = patch.object(checker_status, "mailbox_ref", return_value=self.ref)
        self.mailbox.start()
        self.mailbox_ref.start()
        self.addCleanup(self.mailbox.stop)
        self.addCleanup(self.mailbox_ref.stop)

    def tearDown(self):
        audit = logging.getLogger("checker.audit")
        for handler in tuple(audit.handlers):
            audit.removeHandler(handler)
            handler.flush()
            handler.close()

    def controller(self):
        return runtime_supervisor.PowerController(Path(self.temp.name) / "firebase-admin.json")

    def test_no_power_document_preserves_existing_active_behavior(self):
        controller = self.controller()
        result = controller.poll(force=True)
        self.assertEqual(controller.mode, "active")
        self.assertEqual(result["transition"], None)
        self.assertIsNone(self.ref.data)

    def test_unhashable_local_mode_falls_back_to_active(self):
        with patch.object(runtime_supervisor, "read_json", side_effect=lambda name: {
            "mode": ["paused"],
        } if name == "power-state.json" else {}):
            controller = self.controller()
        self.assertEqual(controller.mode, "active")

    def test_unhashable_remote_mode_does_not_crash_supervisor_poll(self):
        controller = self.controller()
        self.ref.data = {"desired_state": {"mode": "paused"}}
        result = controller.poll(force=True)
        self.assertEqual(controller.mode, "active")
        self.assertIsNone(result["transition"])

    def test_power_pause_duration_starts_when_supervisor_applies_request(self):
        applied_at = datetime(2026, 12, 7, 10, 0, tzinfo=timezone.utc)
        self.ref.read_time = applied_at
        self.ref.data = {
            "desired_state": "paused", "request_id": "pause-1",
            "applied_request_id": "previous", "power_resume_after_seconds": 604800,
            "last_control": {"kind": "power", "action": "off", "duration_seconds": 604800},
        }
        controller = self.controller()
        with patch.object(runtime_supervisor, "audit_event") as audit:
            result = controller.poll(force=True)
        self.assertEqual(result["transition"], "paused")
        self.assertEqual(controller.mode, "paused")
        self.assertEqual(self.ref.data["desired_state"], "paused")
        self.assertEqual(self.ref.data["resume_at"], applied_at + timedelta(days=7))
        self.assertEqual(self.ref.data["power_resume_after_seconds"], None)
        self.assertEqual(self.ref.data["applied_request_id"], "pause-1")
        self.assertFalse(controller.cleanup_pending)
        audit.assert_any_call(
            "power_control_applied", request_id="pause-1", kind="power",
            action="off", target=None, desired_state="paused",
            duration_seconds=604800,
            scheduled_resume_at=runtime_supervisor._audit_time(applied_at + timedelta(days=7)),
        )

    def test_supervisor_answers_remote_power_status_with_effective_state(self):
        self.ref.data = {
            "desired_state": "paused",
            "request_id": "pause-remote",
            "applied_request_id": "old-request",
            "status_request_id": "status-query-1",
            "modules": {"mailboxes": True, "heartbeat": False},
            "cadences": {"power_mailbox": 60, "heartbeat": 120},
        }
        controller = self.controller()
        result = controller.poll(force=True)
        self.assertEqual(result["transition"], "paused")
        self.assertEqual(self.ref.data["status_response_request_id"], "status-query-1")
        response = self.ref.data["status_response"]
        self.assertEqual(response["desired_state"], "paused")
        self.assertEqual(response["applied_state"], "paused")
        self.assertFalse(response["modules"]["heartbeat"])
        self.assertEqual(response["cadences"]["heartbeat"], 120)

    def test_master_pause_schedules_power_read_for_resume_deadline(self):
        started = datetime(2026, 12, 7, 10, 0, tzinfo=timezone.utc)
        self.ref.read_time = started
        self.ref.data = {
            "desired_state": "paused", "request_id": "pause-1",
            "applied_request_id": "previous", "power_resume_after_seconds": 600,
            "cadences": {"power_mailbox": 3600},
        }
        controller = self.controller()
        with patch.object(runtime_supervisor.time, "monotonic", return_value=100):
            controller.poll(force=True)
        self.assertEqual(controller.next_poll, 700)

    def test_resume_request_sets_cleanup_pending_for_one_resume_sweep(self):
        controller = self.controller()
        controller.mode = "paused"
        controller._save_local()
        self.ref.read_time = datetime(2026, 12, 7, 12, 0, tzinfo=timezone.utc)
        self.ref.data = {
            "desired_state": "active", "resume_at": None,
            "applied_state": "paused", "request_id": "resume-1",
            "applied_request_id": "pause-1",
            "forced_resume_cleanup_pending": True,
        }
        result = controller.poll(force=True)
        self.assertEqual(result["transition"], "resumed")
        self.assertEqual(controller.mode, "active")
        self.assertTrue(controller.cleanup_pending)
        self.assertEqual(self.ref.data["applied_request_id"], "resume-1")

    def test_acknowledged_power_on_after_supervisor_restart_still_schedules_cleanup(self):
        runtime_control.write_json("power-state.json", {
            "mode": "paused", "cleanup_pending": True,
        })
        controller = self.controller()
        self.ref.data = {
            "desired_state": "active", "applied_state": "active",
            "request_id": "resume-1", "applied_request_id": "resume-1",
            "forced_resume_cleanup_pending": False,
        }
        result = controller.poll(force=True)
        self.assertEqual(result["transition"], "resumed")
        self.assertTrue(controller.cleanup_pending)

    def test_cleanup_marker_survives_a_following_cadence_command(self):
        controller = self.controller()
        controller.mode = "paused"
        controller._save_local()
        self.ref.data = {
            "desired_state": "active", "request_id": "cadence-2",
            "applied_request_id": "pause-1", "applied_state": "paused",
            "forced_resume_cleanup_pending": True,
            "last_control": {"kind": "cadence", "action": "set"},
            "cadences": {"heartbeat": 120},
        }
        result = controller.poll(force=True)
        self.assertEqual(result["transition"], "resumed")
        self.assertTrue(controller.cleanup_pending)
        self.assertFalse(self.ref.data["forced_resume_cleanup_pending"])

    def test_timed_module_off_is_restored_at_its_deadline(self):
        applied_at = datetime.now(timezone.utc)
        self.ref.read_time = applied_at
        self.ref.data = {
            "desired_state": "active", "request_id": "heartbeat-1",
            "applied_request_id": "previous",
            "last_control": {
                "kind": "module", "action": "off", "target": "heartbeat",
                "duration_seconds": 432000,
            },
            "modules": {"heartbeat": False},
            "module_resume_after_seconds": {"heartbeat": 432000},
        }
        controller = self.controller()
        with patch.object(runtime_supervisor, "audit_event") as audit:
            controller.poll(force=True)
            self.assertFalse(runtime_control.service_config()["modules"]["heartbeat"])
            self.assertEqual(
                self.ref.data["module_resume_at"]["heartbeat"],
                applied_at + timedelta(days=5),
            )

            self.ref.read_time = applied_at + timedelta(days=5, seconds=1)
            controller.poll(force=True)
        self.assertTrue(runtime_control.service_config()["modules"]["heartbeat"])
        self.assertNotIn("heartbeat", self.ref.data["module_resume_at"])
        audit.assert_any_call(
            "power_control_applied", request_id="heartbeat-1", kind="module",
            action="off", target="heartbeat", desired_state="active",
            duration_seconds=432000,
            scheduled_resume_at=runtime_supervisor._audit_time(applied_at + timedelta(days=5)),
        )
        audit.assert_any_call(
            "module_timer_expired", module="heartbeat", action="on",
            scheduled_resume_at=runtime_supervisor._audit_time(applied_at + timedelta(days=5)),
            master_state="active",
        )

    def test_power_control_audit_records_requested_cadence_value(self):
        self.ref.data = {
            "desired_state": "active", "request_id": "cadence-1",
            "applied_request_id": "previous", "applied_state": "active",
            "last_control": {
                "kind": "cadence", "action": "set", "target": "heartbeat", "seconds": 60,
            },
            "cadences": {"heartbeat": 60},
        }
        controller = self.controller()
        with patch.object(runtime_supervisor, "audit_event") as audit:
            controller.poll(force=True)
        audit.assert_any_call(
            "power_control_applied", request_id="cadence-1", kind="cadence",
            action="set", target="heartbeat", desired_state="active", cadence_seconds=60,
        )

    def test_timed_master_resume_is_audited_when_its_deadline_expires(self):
        resume_at = datetime(2026, 12, 8, 10, 0, tzinfo=timezone.utc)
        self.ref.read_time = resume_at + timedelta(seconds=1)
        self.ref.data = {
            "desired_state": "paused", "applied_state": "paused",
            "request_id": "power-off-1", "applied_request_id": "power-off-1",
            "resume_at": resume_at,
            "last_control": {"kind": "power", "action": "off", "duration_seconds": 120},
        }
        controller = self.controller()
        controller.mode = "paused"
        controller._save_local()
        with patch.object(runtime_supervisor, "audit_event") as audit:
            result = controller.poll(force=True)
        self.assertEqual(result["transition"], "resumed")
        audit.assert_any_call(
            "power_timer_expired",
            scheduled_resume_at=runtime_supervisor._audit_time(resume_at), state="active",
        )

    def test_supervisor_applies_newer_module_pause_before_old_local_timer_expires(self):
        now = datetime.now(timezone.utc)
        runtime_control.write_json("service-config.json", {
            "modules": {"heartbeat": False},
            "module_resume_at": {"heartbeat": (now - timedelta(seconds=1)).timestamp()},
        })
        self.ref.read_time = now
        self.ref.data = {
            "desired_state": "active", "applied_state": "active",
            "modules": {"heartbeat": False},
            "module_resume_at": {"heartbeat": now + timedelta(days=5)},
        }
        controller = self.controller()
        controller.poll(force=True)
        saved = runtime_control.service_config()
        self.assertFalse(saved["modules"]["heartbeat"])
        self.assertEqual(
            saved["module_resume_at"]["heartbeat"],
            (now + timedelta(days=5)).timestamp(),
        )

    def test_local_clock_skew_does_not_expire_server_future_module_timer(self):
        server_now = datetime(2026, 12, 7, 10, 0, tzinfo=timezone.utc)
        resume_at = server_now + timedelta(seconds=60)
        self.ref.read_time = server_now
        self.ref.data = {
            "desired_state": "active", "applied_state": "active",
            "modules": {"heartbeat": False},
            "module_resume_at": {"heartbeat": resume_at},
        }
        controller = self.controller()
        with patch.object(runtime_control.time, "time", return_value=resume_at.timestamp() + 60):
            controller.poll(force=True)
            saved = runtime_control.service_config()
        self.assertFalse(saved["modules"]["heartbeat"])
        self.assertEqual(saved["module_resume_at"]["heartbeat"], resume_at.timestamp())

    def test_module_pause_schedules_power_read_for_resume_deadline(self):
        started = datetime(2026, 12, 7, 10, 0, tzinfo=timezone.utc)
        self.ref.read_time = started
        self.ref.data = {
            "desired_state": "active", "request_id": "module-1",
            "applied_request_id": "previous", "modules": {"heartbeat": False},
            "module_resume_after_seconds": {"heartbeat": 600},
            "cadences": {"power_mailbox": 3600},
        }
        controller = self.controller()
        with patch.object(runtime_supervisor.time, "monotonic", return_value=100):
            controller.poll(force=True)
        self.assertEqual(controller.next_poll, 700)

    def test_newer_master_pause_is_not_overridden_by_an_expired_local_timer(self):
        now = datetime.now(timezone.utc)
        future = now + timedelta(hours=1)
        runtime_control.write_json("power-state.json", {
            "mode": "paused", "resume_at": (now - timedelta(seconds=1)).timestamp(),
        })
        self.ref.read_time = now
        self.ref.data = {
            "desired_state": "paused", "applied_state": "paused",
            "resume_at": future,
        }
        controller = self.controller()
        result = controller.poll(force=True)
        self.assertIsNone(result["transition"])
        self.assertEqual(controller.mode, "paused")
        self.assertEqual(controller.resume_at, future.timestamp())

    def test_malformed_power_and_module_timestamps_do_not_crash_supervisor(self):
        self.ref.data = {
            "desired_state": "paused", "resume_at": float("nan"),
            "applied_state": "paused", "modules": {"heartbeat": False},
            "module_resume_at": {
                "heartbeat": float("nan"),
                "app_versions": datetime.now(timezone.utc) + timedelta(days=31),
            },
        }
        controller = self.controller()
        self.assertEqual(controller.poll(force=True)["transition"], "paused")
        self.assertEqual(controller.mode, "paused")
        self.assertFalse(runtime_control.service_config()["modules"]["heartbeat"])
        self.assertIsNone(self.ref.data["resume_at"])
        self.assertEqual(self.ref.data["module_resume_at"], {})

    def test_expired_master_pause_resumes_without_forced_resume_cleanup(self):
        now = datetime.now(timezone.utc)
        runtime_control.write_json("power-state.json", {
            "mode": "paused", "resume_at": (now - timedelta(seconds=1)).timestamp(),
        })
        self.ref.read_time = now
        self.ref.data = {
            "desired_state": "paused", "resume_at": now - timedelta(seconds=1),
            "applied_state": "paused",
        }
        controller = self.controller()
        result = controller.poll(force=True)
        self.assertEqual(result["transition"], "resumed")
        self.assertEqual(controller.mode, "active")
        self.assertFalse(controller.cleanup_pending)
        self.assertEqual(self.ref.data["desired_state"], "active")
        self.assertIsNone(self.ref.data["resume_at"])

    def test_cadence_request_updates_saved_supervisor_config(self):
        self.ref.data = {
            "request_id": "cadence-1", "applied_request_id": "previous",
            "cadences": {"power_mailbox": 300}, "applied_state": "active",
        }
        controller = self.controller()
        controller.poll(force=True)
        self.assertEqual(runtime_control.service_config()["cadences"]["power_mailbox"], 300)
        self.assertEqual(self.ref.data["cadences"]["power_mailbox"], 300)

    def test_power_control_reads_once_per_configured_interval(self):
        self.ref.data = {
            "desired_state": "active", "applied_state": "active",
            "cadences": {"power_mailbox": 300},
        }
        controller = self.controller()
        controller.poll(force=True)
        reads = self.ref.get_calls
        controller.poll()
        self.assertEqual(self.ref.get_calls, reads)
        self.assertEqual(runtime_control.service_config()["cadences"]["power_mailbox"], 300)

    def test_log_cleanup_schedule_checks_hourly_with_resume_priority(self):
        deadline = runtime_supervisor.next_log_cleanup_deadline(
            1000, now_wall=1600, now_monotonic=100,
        )
        self.assertEqual(deadline, 3100)
        self.assertFalse(runtime_supervisor.log_cleanup_due(False, 3099, deadline, 0))
        self.assertTrue(runtime_supervisor.log_cleanup_due(False, 3100, deadline, 0))
        self.assertTrue(runtime_supervisor.log_cleanup_due(True, 2000, deadline, 0))
        self.assertFalse(runtime_supervisor.log_cleanup_due(True, 2000, deadline, 2001))

    def test_mailbox_failure_keeps_last_known_paused_state(self):
        runtime_control.write_json("power-state.json", {"mode": "paused"})
        controller = self.controller()
        before = time.monotonic()
        with patch.object(checker_status, "mailbox", side_effect=OSError("offline")):
            result = controller.poll(force=True)
        self.assertEqual(controller.mode, "paused")
        self.assertIsNone(result["transition"])
        self.assertGreaterEqual(controller.next_poll - before, 14)
        self.assertLessEqual(controller.next_poll - before, 16)

    def test_unconfirmed_local_power_change_fails_closed_until_firestore_syncs(self):
        runtime_control.write_json("power-state.json", {
            "mode": "active", "resume_at": None, "sync_pending": True,
        })
        controller = self.controller()
        self.assertEqual(controller.mode, "paused")
        with patch.object(checker_status, "mailbox", side_effect=OSError("offline")):
            controller.poll(force=True)
        self.assertEqual(controller.mode, "paused")

    def test_config_sync_marker_fails_closed_when_firestore_is_unavailable(self):
        runtime_control.write_json("service-config-sync.json", {"pending": True})
        controller = self.controller()
        self.assertTrue(controller.config_sync_pending)
        self.assertEqual(controller.mode, "paused")
        with patch.object(checker_status, "mailbox", side_effect=OSError("offline")):
            controller.poll(force=True)
        self.assertTrue(controller.config_sync_pending)
        self.assertEqual(controller.mode, "paused")

    def test_module_change_sync_marker_prevents_stale_start_after_ack_loss(self):
        self.ref.data = {
            "desired_state": "active", "applied_state": "active",
            "request_id": "module-1", "applied_request_id": "previous",
            "modules": {"heartbeat": False},
        }
        controller = self.controller()
        update = self.ref.update

        def apply_then_lose_ack(fields, option=None, **kwargs):
            update(fields, option=option, **kwargs)
            raise OSError("connection lost after commit")

        with patch.object(self.ref, "update", side_effect=apply_then_lose_ack):
            controller.poll(force=True)
        self.assertTrue(controller.config_sync_pending)
        self.assertTrue(runtime_control.read_json("service-config-sync.json")["pending"])
        self.assertTrue(runtime_control.service_config()["modules"]["heartbeat"])

        restarted = self.controller()
        self.assertEqual(restarted.mode, "paused")
        with patch.object(checker_status, "mailbox", side_effect=OSError("offline")):
            restarted.poll(force=True)
        self.assertEqual(restarted.mode, "paused")
        self.assertTrue(restarted.config_sync_pending)

    def test_config_sync_gate_clears_after_authoritative_config_is_saved(self):
        runtime_control.write_json("service-config-sync.json", {"pending": True})
        self.ref.data = {
            "desired_state": "active", "applied_state": "active",
            "modules": {"heartbeat": False},
        }
        controller = self.controller()
        result = controller.poll(force=True)
        self.assertEqual(result["transition"], "resumed")
        self.assertEqual(controller.mode, "active")
        self.assertFalse(controller.config_sync_pending)
        self.assertFalse(runtime_control.read_json("service-config-sync.json")["pending"])
        self.assertFalse(runtime_control.service_config()["modules"]["heartbeat"])

    def test_log_cleanup_runs_only_when_a_forced_resume_is_pending(self):
        controller = self.controller()
        controller.client = self.client
        with patch.object(runtime_supervisor, "cleanup_exports", return_value=True) as cleanup:
            self.assertFalse(runtime_supervisor.cleanup_after_resume(controller))
            cleanup.assert_not_called()
            controller.cleanup_pending = True
            self.assertTrue(runtime_supervisor.cleanup_after_resume(controller))
        cleanup.assert_called_once()
        self.assertEqual(cleanup.call_args.args[0], self.client)
        self.assertIn("should_continue", cleanup.call_args.kwargs)
        self.assertFalse(controller.cleanup_pending)

    def test_resume_cleanup_starts_as_a_daemon_without_running_inline(self):
        controller = self.controller()
        controller.cleanup_pending = True
        controller.client = self.client

        class DeferredThread:
            def __init__(self, *, target, name, daemon):
                self.target = target
                self.name = name
                self.daemon = daemon
                self.started = False
            def start(self):
                self.started = True

        with patch.object(runtime_supervisor.threading, "Thread", DeferredThread), \
                patch.object(runtime_supervisor, "cleanup_after_resume") as cleanup:
            thread = runtime_supervisor.start_resume_cleanup(controller)
        self.assertTrue(thread.started)
        self.assertTrue(thread.daemon)
        cleanup.assert_not_called()

    def test_periodic_cleanup_does_not_require_a_force_resume_flag(self):
        controller = self.controller()
        controller.mode = "active"
        controller.client = self.client
        self.assertFalse(controller.cleanup_pending)
        with patch.object(runtime_supervisor, "cleanup_exports", return_value=True) as cleanup:
            thread = runtime_supervisor.start_log_cleanup(controller)
            thread.join(timeout=2)
        self.assertFalse(thread.is_alive())
        cleanup.assert_called_once()
        self.assertEqual(cleanup.call_args.args[0], self.client)
        self.assertFalse(controller.cleanup_pending)

    def test_old_cleanup_thread_cannot_clear_a_later_force_resume(self):
        controller = self.controller()
        controller.cleanup_pending = True
        controller.cleanup_generation = 4
        controller.client = self.client

        def second_resume(_client, **_kwargs):
            controller.cleanup_generation = 5
            controller.cleanup_pending = True
            return True

        with patch.object(runtime_supervisor, "cleanup_exports", side_effect=second_resume):
            self.assertTrue(runtime_supervisor.cleanup_after_resume(controller, generation=4))
        self.assertTrue(controller.cleanup_pending)
        self.assertEqual(controller.cleanup_generation, 5)

    def test_repause_and_second_force_resume_advance_cleanup_generation(self):
        controller = self.controller()
        controller.mode = "active"
        controller.cleanup_pending = True
        controller.cleanup_generation = 4
        self.ref.data = {
            "desired_state": "paused", "request_id": "pause-1",
            "last_control": {"kind": "power", "action": "off"},
        }
        controller.poll(force=True)
        self.assertFalse(controller.cleanup_pending)
        self.assertEqual(controller.cleanup_generation, 5)

        self.ref.data.update({
            "desired_state": "active", "request_id": "resume-2",
            "applied_request_id": "pause-1", "forced_resume_cleanup_pending": True,
            "last_control": {"kind": "power", "action": "on"},
        })
        controller.poll(force=True)
        self.assertTrue(controller.cleanup_pending)
        self.assertEqual(controller.cleanup_generation, 6)

    def test_cleanup_clear_is_serialized_with_a_new_resume(self):
        controller = self.controller()
        controller.cleanup_pending = True
        controller.cleanup_generation = 4
        save_started = threading.Event()
        allow_save = threading.Event()
        queue_started = threading.Event()
        queue_finished = threading.Event()
        saves = [0]

        def save_local_snapshot():
            snapshot = {
                "cleanup_pending": controller.cleanup_pending,
                "cleanup_generation": controller.cleanup_generation,
            }
            saves[0] += 1
            if saves[0] == 1:
                save_started.set()
                allow_save.wait(2)
            runtime_control.write_json("power-state.json", snapshot)

        with patch.object(controller, "_save_local", side_effect=save_local_snapshot):
            clear_thread = threading.Thread(target=controller.clear_cleanup_pending, args=(4,))
            clear_thread.start()
            self.assertTrue(save_started.wait(1))

            def queue_second_resume():
                queue_started.set()
                controller.queue_cleanup()
                controller._save_local()
                queue_finished.set()

            resume_thread = threading.Thread(target=queue_second_resume)
            resume_thread.start()
            self.assertTrue(queue_started.wait(1))
            self.assertFalse(queue_finished.wait(0.05))
            allow_save.set()
            clear_thread.join(2)
            resume_thread.join(2)
        self.assertFalse(clear_thread.is_alive())
        self.assertFalse(resume_thread.is_alive())
        self.assertTrue(controller.cleanup_pending)
        saved = runtime_control.read_json("power-state.json")
        self.assertTrue(saved["cleanup_pending"])
        self.assertEqual(saved["cleanup_generation"], 5)

    def test_repausing_defers_an_unfinished_cleanup_until_next_forced_resume(self):
        controller = self.controller()
        controller.mode = "active"
        controller.cleanup_pending = True
        self.ref.data = {
            "desired_state": "paused", "request_id": "pause-again",
            "last_control": {"kind": "power", "action": "off"},
        }
        result = controller.poll(force=True)
        self.assertEqual(result["transition"], "paused")
        self.assertFalse(controller.cleanup_pending)

    def test_supervisor_stays_alive_without_worker_during_config_sync(self):
        class StopAfterPause:
            def __init__(self):
                self.waited = False
            def is_set(self):
                return self.waited
            def wait(self, _seconds):
                self.waited = True
                return True

        class PausedController:
            mode = "active"
            config_sync_pending = True
            client = None
            cleanup_pending = False
            def __init__(self, *_args): pass
            def poll(self, **_kwargs): return {"transition": None}

        stop = StopAfterPause()
        with patch.object(runtime_supervisor, "configure_logging"), \
                patch.object(runtime_supervisor.signal, "signal"), \
                patch.object(runtime_supervisor, "bootstrap_alive", return_value=True), \
                patch.object(runtime_supervisor, "python_for", return_value=Path("python")), \
                patch.object(runtime_supervisor, "git", return_value="a" * 40), \
                patch.object(runtime_supervisor, "release_metadata", return_value={
                    "version": "v1.2.0", "commit": "a" * 40,
                }), \
                patch.object(runtime_supervisor, "bootstrap_metadata", return_value={
                    "version": "v1.2.0", "commit": "b" * 40,
                }), \
                patch.object(runtime_supervisor, "PowerController", PausedController), \
                patch.object(runtime_supervisor.threading, "Event", return_value=stop), \
                patch.object(runtime_supervisor, "log_cleanup_due") as cleanup_due, \
                patch.object(runtime_supervisor.subprocess, "Popen") as spawn, \
                patch.object(runtime_supervisor, "stop_worker") as stop_worker, \
                patch.object(runtime_supervisor, "read_json", return_value={}), \
                patch.object(runtime_supervisor, "write_json") as write_json, \
                patch.object(runtime_supervisor, "write_service_config"), \
                patch("sys.argv", ["runtime_supervisor.py", "unused-key"]):
            self.assertEqual(runtime_supervisor.main(), 0)
        spawn.assert_not_called()
        self.assertTrue(any(call.args[0] == "supervisor-ready.json"
                            and call.args[1].get("state") == "paused"
                            for call in write_json.call_args_list))
        cleanup_due.assert_not_called()
        stop_worker.assert_called_once_with(None)

    def test_periodic_cleanup_catches_up_after_power_resume(self):
        class ResumeAfterPause:
            def __init__(self):
                self.waits = 0
                self.power = None
            def is_set(self):
                return self.waits >= 2
            def wait(self, _seconds):
                self.waits += 1
                if self.waits == 1:
                    self.power.mode = "active"
                    self.power.client = object()
                return self.is_set()

        class PausedThenActiveController:
            mode = "paused"
            config_sync_pending = False
            cleanup_pending = False
            cleanup_generation = 0
            client = None
            def __init__(self, *_args): pass
            def poll(self, **_kwargs): return {"transition": None}
            def cleanup_state(self): return self.cleanup_pending, self.cleanup_generation

        stop = ResumeAfterPause()
        controller = PausedThenActiveController()
        stop.power = controller
        service_config = {
            "cadences": {"checker_updates": 3600},
            "modules": {"checker_updates": False},
        }
        with patch.object(runtime_supervisor, "RUNTIME", Path(self.temp.name)), \
                patch.object(runtime_supervisor, "configure_logging"), \
                patch.object(runtime_supervisor.signal, "signal"), \
                patch.object(runtime_supervisor, "bootstrap_alive", return_value=True), \
                patch.object(runtime_supervisor, "python_for", return_value=Path("python")), \
                patch.object(runtime_supervisor, "git", return_value="a" * 40), \
                patch.object(runtime_supervisor, "release_metadata", return_value={
                    "version": "v1.2.0", "commit": "a" * 40,
                }), \
                patch.object(runtime_supervisor, "bootstrap_metadata", return_value={
                    "version": "v1.2.0", "commit": "b" * 40,
                }), \
                patch.object(runtime_supervisor, "PowerController", return_value=controller), \
                patch.object(runtime_supervisor.threading, "Event", return_value=stop), \
                patch.object(runtime_supervisor, "service_config", return_value=service_config), \
                patch.object(runtime_supervisor, "read_json", side_effect=lambda name: (
                    {"last_sweep_at": 0} if name == "log-cleanup-schedule.json" else {}
                )), \
                patch.object(runtime_supervisor, "write_json"), \
                patch.object(runtime_supervisor, "write_service_config"), \
                patch.object(runtime_supervisor, "start_log_cleanup") as start_cleanup, \
                patch.object(runtime_supervisor.subprocess, "Popen"), \
                patch.object(runtime_supervisor, "stop_worker"), \
                patch("sys.argv", ["runtime_supervisor.py", "unused-key"]):
            self.assertEqual(runtime_supervisor.main(), 0)

        start_cleanup.assert_called_once_with(controller, None)

    def test_disabling_mailbox_module_stops_regular_command_reads(self):
        class ToggleStop:
            def __init__(self):
                self.waits = 0
            def is_set(self):
                return self.waits >= 2
            def wait(self, _seconds):
                self.waits += 1
                if self.waits == 1:
                    runtime_control.write_service_config({
                        "modules": {"mailboxes": True},
                    })
                return self.is_set()

        runtime_control.write_service_config({"modules": {"mailboxes": False}})
        stop = ToggleStop()
        with patch.object(checker_status, "mailbox_until_available",
                          return_value=(self.client, object())), \
                patch.object(runtime_control, "process_commands") as process:
            runtime_control.serve_commands(Path("unused-key"), "checker-status", stop)
        process.assert_called_once_with(self.client)


if __name__ == "__main__":
    unittest.main()

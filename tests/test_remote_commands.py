"""Laptop-side request construction and log-download protocol tests."""

import base64
from datetime import datetime, timezone
import io
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import remote_commands
import checker_status
from google.api_core.exceptions import FailedPrecondition


class Snapshot:
    def __init__(self, data, version=0):
        self.data = dict(data)
        self.update_time = version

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
        self.data.update(fields)

    def collection(self, _name):
        return self.chunks


def arguments(**overrides):
    values = {
        "restart_worker": False,
        "logs": None,
        "stats": False,
        "defaults": False,
        "interval": None,
        "feed": None,
        "feed_interval": None,
        "parsed_feed_intervals": None,
        "output": None,
    }
    values.update(overrides)
    return SimpleNamespace(**values)


class RemoteCommandTests(unittest.TestCase):
    def test_feed_interval_cli_parser_validates_overrides_and_default(self):
        self.assertEqual(checker_status.parse_feed_intervals([
            "notices=300", "placement_company=default", "internship_company=1800",
        ]), {"notices": 300, "placement_company": None, "internship_company": 1800})
        for invalid in ("unknown=30", "notices=0", "notices=1801", "notices=abc"):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                checker_status.parse_feed_intervals([invalid])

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
            interval=15,
            feed=["notices=off", "placement_company=on", "internship_company=off"],
        )), 0)

        self.assertEqual(mailbox.request["action"], "settings")
        self.assertEqual(mailbox.request["interval"], 15)
        self.assertEqual(mailbox.request["feeds"], {
            "notices": False,
            "placement_company": True,
            "internship_company": False,
        })

    def test_settings_request_includes_per_feed_overrides_and_default_clears(self):
        mailbox = Mailbox(reply={"interval": 5})
        args = arguments(interval=5, feed_interval=[
            "notices=300", "placement_company=default", "internship_company=1800",
        ], parsed_feed_intervals={
            "notices": 300, "placement_company": None, "internship_company": 1800,
        })
        self.assertEqual(self.execute(mailbox, args), 0)
        self.assertEqual(mailbox.request["feed_intervals"], {
            "notices": 300, "placement_company": None, "internship_company": 1800,
        })

    def test_stats_and_worker_restart_use_their_named_mailboxes(self):
        stats = Mailbox(reply={"runtime": {"runtime_version": "v1.1.11"}})
        worker = Mailbox(reply={"message": "Worker restart queued"})
        with patch("checker_status.mailbox_ref", side_effect=lambda _client, name: {
            "stats": stats,
            "worker": worker,
        }[name]), patch("sys.stdout", new_callable=io.StringIO):
            self.assertEqual(remote_commands.execute(object(), arguments(stats=True)), 0)
            self.assertEqual(remote_commands.execute(object(), arguments(restart_worker=True)), 0)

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
        failed.set = lambda request, **_kwargs: setattr(
            failed, "data", {**request, "state": "failed", "error": "service unavailable"}
        )
        with patch("checker_status.mailbox_ref", return_value=failed), patch(
            "sys.stdout", new_callable=io.StringIO,
        ):
            with self.assertRaisesRegex(ValueError, "service unavailable"):
                remote_commands.execute(object(), arguments(stats=True))

        busy = Mailbox(previous={
            "state": "running", "requested_at": datetime.now(timezone.utc),
        })
        with patch("checker_status.mailbox_ref", return_value=busy):
            with self.assertRaisesRegex(ValueError, "already busy"):
                remote_commands.execute(object(), arguments(stats=True))
        self.assertIsNone(busy.request)



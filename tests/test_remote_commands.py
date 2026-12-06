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


class Snapshot:
    def __init__(self, data):
        self.data = data

    def to_dict(self):
        return dict(self.data)


class ChunkDocument:
    def __init__(self, data):
        self.data = dict(data)

    def get(self, **_kwargs):
        return Snapshot(self.data)

    def set(self, fields, merge=False, **_kwargs):
        if merge:
            self.data.update(fields)
        else:
            self.data = dict(fields)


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

    def get(self, **_kwargs):
        return Snapshot(self.data)

    def set(self, data, **_kwargs):
        self.request = dict(data)
        self.data = {**data, "state": "complete", "result": self.reply}

    def update(self, fields, **_kwargs):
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
        "output": None,
    }
    values.update(overrides)
    return SimpleNamespace(**values)


class RemoteCommandTests(unittest.TestCase):
    def execute(self, mailbox, args):
        with patch("checker_status.mailbox_ref", return_value=mailbox), patch(
            "sys.stdout", new_callable=io.StringIO,
        ):
            return remote_commands.execute(object(), args)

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



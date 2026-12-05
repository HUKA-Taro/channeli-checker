"""Log exports must fail explicitly before uploading an incomplete archive."""

from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
import os
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import checker_status
import runtime_control as control


class Mailbox:
    def __init__(self, data=None):
        self.data = data or {"state": "idle"}
        self.read_time = datetime.now(timezone.utc)
        self.update_time = self.read_time

    def get(self, **options):
        return SimpleNamespace(to_dict=lambda: dict(self.data),
                               read_time=self.read_time, update_time=self.update_time)

    def update(self, values, **options):
        self.data.update(values)
        return SimpleNamespace(update_time=self.update_time)

    def collection(self, name):
        raise AssertionError("An oversized export must never upload chunks")


class ExportLimitTests(unittest.TestCase):
    def run_export(self, files, source_limit, archive_limit, mode="all"):
        refs = {name: Mailbox() for name in ("settings", "stats", "worker")}
        refs["logs"] = Mailbox({"state": "pending", "request_id": "limit-test",
                                "requested_at": datetime.now(timezone.utc),
                                "action": "logs", "range": mode})
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name, contents in files.items():
                (root / name).write_bytes(contents)
            with (
                patch.dict(os.environ, {"CHECKER_MANAGED": "1"}),
                patch.object(control, "RUNTIME", root),
                patch.object(control, "MAX_LOG_SOURCE_BYTES", source_limit),
                patch.object(control, "MAX_LOG_ARCHIVE_BYTES", archive_limit),
                patch.object(control, "cleanup_exports"),
                patch.object(control, "audit_event"),
                patch.object(checker_status, "mailbox_ref", side_effect=lambda client, name: refs[name]),
            ):
                client = SimpleNamespace(write_option=lambda **options: options)
                control.process_commands(client)
        return refs["logs"].data

    def test_source_limit_applies_to_aggregate_files(self):
        result = self.run_export({"checker.log": b"x" * 60,
                                  "supervisor.log": b"y" * 60}, 100, 1000)
        self.assertEqual(result["state"], "failed")
        self.assertIn("source limit", result["error"])
        self.assertNotIn("chunks_available", result)

    def test_recent_export_is_bounded_before_filtering(self):
        result = self.run_export({"checker.log": b"old log" * 30}, 100, 1000, "recent")
        self.assertEqual(result["state"], "failed")
        self.assertIn("source limit", result["error"])

    def test_archive_limit_includes_zip_metadata(self):
        result = self.run_export({"checker.log": b"x"}, 100, 50)
        self.assertEqual(result["state"], "failed")
        self.assertIn("archive limit", result["error"])


if __name__ == "__main__":
    unittest.main()

"""One-shot worker CLI checks without Firebase or live feed requests."""

import json
import sys
import unittest
from contextlib import redirect_stdout
from io import StringIO
from unittest.mock import patch

import run_local


class RunLocalCheckModeTests(unittest.TestCase):
    def invoke(self, successful_feeds):
        def poll_once(snapshot):
            snapshot.data = json.dumps({
                "feeds": {
                    name: {"records": {"sample": {"hash": "test"}}}
                    for name in successful_feeds
                },
            }).encode("utf-8")

        output = StringIO()
        with (
            patch.object(run_local, "configure_logging"),
            patch.object(run_local, "poll_feeds", side_effect=poll_once),
            patch.object(sys, "argv", ["run_local.py", "--check"]),
            redirect_stdout(output),
        ):
            result = run_local.main()
        return result, output.getvalue()

    def test_check_mode_reports_success_for_all_three_feeds(self):
        result, output = self.invoke({"notices", "placement_company", "internship_company"})

        self.assertEqual(result, 0)
        self.assertIn("notices: OK", output)
        self.assertIn("placement_company: OK", output)
        self.assertIn("internship_company: OK", output)

    def test_check_mode_returns_failure_when_a_feed_has_no_snapshot(self):
        result, output = self.invoke({"notices", "placement_company"})

        self.assertEqual(result, 1)
        self.assertIn("internship_company: FAILED", output)


if __name__ == "__main__":
    unittest.main()

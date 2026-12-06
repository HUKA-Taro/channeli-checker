"""HTTP edge cases for the independent feed polling paths."""

from datetime import datetime, timedelta, timezone
import json
import tempfile
from pathlib import Path
import unittest
from unittest.mock import patch

import poller
import runtime_control
from run_local import Snapshot


def http_response(status, payload=None, headers=None):
    response = poller.requests.Response()
    response.status_code = status
    response.headers.update(headers or {})
    response.url = "https://feed.example.test/"
    response._content = json.dumps(payload).encode("utf-8") if payload is not None else b""
    return response


class PollerHttpMatrixTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.runtime = Path(self.temp.name)
        self.runtime_patch = patch.object(runtime_control, "RUNTIME", self.runtime)
        self.runtime_patch.start()
        runtime_control.write_json("settings.json", {
            "interval": 5,
            "feeds": {
                "notices": True,
                "placement_company": False,
                "internship_company": False,
            },
        })

    def tearDown(self):
        audit = __import__("logging").getLogger("checker.audit")
        for handler in tuple(audit.handlers):
            audit.removeHandler(handler)
            handler.close()
        self.runtime_patch.stop()
        self.temp.cleanup()

    def test_not_modified_response_is_success_and_clears_backoff(self):
        checked = datetime.now(timezone.utc).isoformat()
        snapshot = Snapshot()
        snapshot.upload_blob(json.dumps({"feeds": {
            "notices": {
                "records": {"notice-1": {"hash": "original"}},
                "etag": "notice-etag",
                "url": poller.feeds()["notices"]["url"],
                "retry_count": 2,
                "retry_until": (datetime.now(timezone.utc) - timedelta(seconds=1)).isoformat(),
                "checked_at": checked,
            },
        }}), overwrite=True)

        with patch.object(poller.requests, "get", return_value=http_response(304)) as get, \
             patch.object(poller, "send_push") as send_push:
            poller.poll_feeds(snapshot)

        self.assertEqual(get.call_args.kwargs["headers"]["If-None-Match"], "notice-etag")
        send_push.assert_not_called()
        state = json.loads(snapshot.data)["feeds"]["notices"]
        self.assertEqual(state["records"], {"notice-1": {"hash": "original"}})
        self.assertEqual(state["retry_count"], 0)
        self.assertNotIn("retry_until", state)

    def test_rate_limit_honors_retry_after_without_exiting(self):
        snapshot = Snapshot()
        with patch.object(
            poller.requests, "get",
            return_value=http_response(429, headers={"Retry-After": "17"}),
        ):
            poller.poll_feeds(snapshot)

        state = json.loads(snapshot.data)["feeds"]["notices"]
        delay = (datetime.fromisoformat(state["retry_until"]) - datetime.now(timezone.utc)).total_seconds()
        self.assertEqual(state["retry_count"], 1)
        self.assertGreater(delay, 15)
        self.assertLessEqual(delay, 17)

    def test_client_error_preserves_last_good_records_and_backs_off(self):
        snapshot = Snapshot()
        snapshot.upload_blob(json.dumps({"feeds": {
            "notices": {"records": {"notice-1": {"hash": "last-good"}}, "retry_count": 0},
        }}), overwrite=True)
        with patch.object(poller.requests, "get", return_value=http_response(403)):
            poller.poll_feeds(snapshot)

        state = json.loads(snapshot.data)["feeds"]["notices"]
        self.assertEqual(state["records"], {"notice-1": {"hash": "last-good"}})
        self.assertEqual(state["retry_count"], 1)
        self.assertIn("retry_until", state)
        self.assertEqual(runtime_control.read_json("statistics.json")["notices"]["poll_failures"], 1)

    def test_invalid_json_is_counted_as_request_failure_and_retried(self):
        snapshot = Snapshot()
        response = http_response(200)
        response._content = b"{invalid json"
        with patch.object(poller.requests, "get", return_value=response):
            poller.poll_feeds(snapshot)

        state = json.loads(snapshot.data)["feeds"]["notices"]
        self.assertEqual(state["retry_count"], 1)
        self.assertIn("retry_until", state)
        self.assertEqual(runtime_control.read_json("statistics.json")["notices"]["poll_failures"], 1)


if __name__ == "__main__":
    unittest.main()

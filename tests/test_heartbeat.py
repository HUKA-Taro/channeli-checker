"""Heartbeat publication must survive bad retained state and slow polling."""

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch

import checker_status


class HeartbeatTests(unittest.TestCase):
    def publish(self, feeds, *, roster=None, interval=5, enabled=None, feed_intervals=None):
        now = datetime.now(timezone.utc)
        client = MagicMock()
        snapshot = SimpleNamespace(
            read_time=now, exists=True, update_time=now,
            to_dict=lambda: {"hosts": roster if roster is not None else {}},
        )
        client.document.return_value.get.return_value = snapshot
        config = {"interval": interval, "feeds": enabled or {},
                  "feed_intervals": feed_intervals or {}}
        with patch("runtime_control.settings", return_value=config):
            checker_status.publish_heartbeat(client, "local", feeds)
        batch = client.batch.return_value
        batch.commit.assert_called_once()
        public = batch.set.call_args.args[1]
        hosts = batch.update.call_args.args[1]["hosts"]
        self.assertEqual(hosts["local"]["expires_at"], now + checker_status.HOST_TTL)
        return public, hosts

    def test_bad_feed_does_not_suppress_other_feed_or_host_heartbeat(self):
        now = datetime.now(timezone.utc)
        public, _ = self.publish({
            "notices": {"checked_at": "not a timestamp"},
            "placement_company": {"checked_at": now.isoformat()},
            "internship_company": ["invalid shape"],
        })
        self.assertFalse(public["notices"])
        self.assertTrue(public["placement_company"])
        self.assertFalse(public["internship_company"])

    def test_naive_legacy_timestamp_is_interpreted_as_utc(self):
        checked = datetime.now(timezone.utc).replace(tzinfo=None).isoformat()
        public, _ = self.publish({"notices": {"checked_at": checked}})
        self.assertTrue(public["notices"])

    def test_feed_health_uses_each_configured_interval(self):
        checked = datetime.now(timezone.utc) - timedelta(seconds=200)
        public, _ = self.publish({
            "notices": {"checked_at": checked.isoformat()},
            "placement_company": {"checked_at": checked.isoformat()},
            "internship_company": {"checked_at": checked.isoformat()},
        }, interval=5, feed_intervals={"notices": 300, "placement_company": 30})
        self.assertTrue(public["notices"])
        self.assertFalse(public["placement_company"])
        self.assertFalse(public["internship_company"])

    def test_long_poll_interval_keeps_success_healthy_until_next_expected_poll(self):
        checked = datetime.now(timezone.utc) - timedelta(minutes=8)
        public, _ = self.publish({"notices": {"checked_at": checked.isoformat()}}, interval=600)
        self.assertTrue(public["notices"])

    def test_disabled_stale_failed_and_future_feeds_are_unhealthy(self):
        now = datetime.now(timezone.utc)
        for state, enabled in (
            ({"checked_at": now.isoformat()}, {"notices": False}),
            ({"checked_at": (now - timedelta(minutes=20)).isoformat()}, {}),
            ({"checked_at": now.isoformat(), "retry_count": 1}, {}),
            ({"checked_at": (now + timedelta(minutes=5)).isoformat()}, {}),
        ):
            with self.subTest(state=state, enabled=enabled):
                public, _ = self.publish({"notices": state}, enabled=enabled)
                self.assertFalse(public["notices"])

    def test_malformed_roster_entries_are_pruned_while_valid_hosts_are_combined(self):
        future = datetime.now(timezone.utc) + timedelta(seconds=30)
        public, hosts = self.publish({}, roster={
            "bad-shape": "invalid",
            "bad-expiry": {"expires_at": "invalid", "feeds": {}},
            "naive-expiry": {"expires_at": future.replace(tzinfo=None), "feeds": {}},
            "bad-feeds": {"expires_at": future, "feeds": []},
            "remote": {"expires_at": future, "feeds": {"notices": True}},
        })
        self.assertEqual(set(hosts), {"local", "remote"})
        self.assertTrue(public["notices"])

    def test_malformed_roster_map_does_not_block_publication(self):
        public, hosts = self.publish({}, roster=["invalid"])
        self.assertEqual(set(hosts), {"local"})
        self.assertFalse(public["notices"])


if __name__ == "__main__":
    unittest.main()

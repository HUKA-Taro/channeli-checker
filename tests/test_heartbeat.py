"""Heartbeat publication must survive bad retained state and slow polling."""

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
import unittest
import socket
from unittest.mock import MagicMock, patch

import checker_status
from google.api_core.exceptions import ServiceUnavailable, PermissionDenied


class HeartbeatTests(unittest.TestCase):
    def test_retry_delay_grows_exponentially_and_caps(self):
        self.assertEqual(
            [checker_status.heartbeat_retry_delay(i) for i in range(1, 8)],
            [5, 10, 20, 40, 60, 60, 60],
        )

    def test_retry_policy_resets_after_success_and_nontransient_error(self):
        policy = checker_status.HeartbeatRetryPolicy()
        self.assertEqual(policy.failed(transient=True, normal_interval=30), 5)
        self.assertEqual(policy.failed(transient=True, normal_interval=30), 10)
        policy.succeeded()
        self.assertEqual(policy.failed(transient=True, normal_interval=30), 5)
        self.assertEqual(policy.failed(transient=False, normal_interval=30), 30)
        self.assertEqual(policy.failed(transient=True, normal_interval=30), 5)

    def test_only_transient_transport_failures_are_retryable(self):
        self.assertTrue(checker_status.heartbeat_error_is_transient(
            ServiceUnavailable("temporary Firestore outage"),
        ))
        self.assertTrue(checker_status.heartbeat_error_is_transient(
            socket.gaierror("temporary DNS resolution failure"),
        ))
        self.assertFalse(checker_status.heartbeat_error_is_transient(
            PermissionDenied("service account is not authorized"),
        ))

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
        services = {"cadences": {"heartbeat": 30},
                    "modules": {"heartbeat": True, "mailboxes": True,
                                "app_versions": True, "checker_updates": True},
                    "module_resume_at": {}}
        with patch("runtime_control.settings", return_value=config), \
                patch("runtime_control.service_config", return_value=services):
            checker_status.publish_heartbeat(client, "local", feeds)
        batch = client.batch.return_value
        batch.commit.assert_called_once()
        public = batch.set.call_args.args[1]
        hosts = batch.update.call_args.args[1]["hosts"]
        self.assertEqual(hosts["local"]["expires_at"], now + checker_status.HOST_TTL)
        expected_expiry = max(entry["expires_at"] for entry in hosts.values())
        self.assertEqual(public["expires_at"], expected_expiry)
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

    def test_slow_heartbeat_extends_host_ttl_without_making_stale_feeds_healthy(self):
        now = datetime.now(timezone.utc)
        client = MagicMock()
        snapshot = SimpleNamespace(read_time=now, exists=True, update_time=now,
                                   to_dict=lambda: {"hosts": {}})
        client.document.return_value.get.return_value = snapshot
        config = {"interval": 5, "feeds": {}, "feed_intervals": {}}
        services = {"cadences": {"heartbeat": 3600},
                    "modules": {"heartbeat": True, "mailboxes": True,
                                "app_versions": True, "checker_updates": True},
                    "module_resume_at": {}}
        checked = now - timedelta(minutes=20)
        with patch("runtime_control.settings", return_value=config), \
                patch("runtime_control.service_config", return_value=services):
            checker_status.publish_heartbeat(
                client, "local", {"notices": {"checked_at": checked.isoformat()}},
            )
        roster = client.batch.return_value.update.call_args.args[1]["hosts"]
        public = client.batch.return_value.set.call_args.args[1]
        self.assertEqual(roster["local"]["expires_at"], now + timedelta(hours=3))
        self.assertEqual(public["expires_at"], now + timedelta(hours=3))
        self.assertFalse(public["notices"])

    def test_disabled_heartbeat_publishes_false_for_all_feed_flags(self):
        now = datetime.now(timezone.utc)
        client = MagicMock()
        snapshot = SimpleNamespace(read_time=now, exists=True, update_time=now,
                                   to_dict=lambda: {"hosts": {"other": {
                                       "expires_at": now + timedelta(minutes=5),
                                       "feeds": {"notices": True},
                                   }}})
        client.document.return_value.get.return_value = snapshot
        config = {"interval": 5, "feeds": {}, "feed_intervals": {}}
        services = {"cadences": {"heartbeat": 30},
                    "modules": {"heartbeat": False, "mailboxes": True,
                                "app_versions": True, "checker_updates": True},
                    "module_resume_at": {}}
        with patch("runtime_control.settings", return_value=config), \
                patch("runtime_control.service_config", return_value=services):
            checker_status.publish_heartbeat(client, "local", {}, force_offline=True, retire=True)
        public = client.batch.return_value.set.call_args.args[1]
        self.assertTrue(public["notices"])
        self.assertEqual(public["expires_at"], now + timedelta(minutes=5))
        hosts = client.batch.return_value.update.call_args.args[1]["hosts"]
        self.assertNotIn("local", hosts)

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
        now = datetime.now(timezone.utc)
        future = now + timedelta(seconds=30)
        remote_expiry = now + timedelta(minutes=4)
        public, hosts = self.publish({}, roster={
            "bad-shape": "invalid",
            "bad-expiry": {"expires_at": "invalid", "feeds": {}},
            "naive-expiry": {"expires_at": future.replace(tzinfo=None), "feeds": {}},
            "bad-feeds": {"expires_at": future, "feeds": []},
            "remote": {"expires_at": remote_expiry, "feeds": {"notices": True}},
        })
        self.assertEqual(set(hosts), {"local", "remote"})
        self.assertTrue(public["notices"])
        self.assertEqual(public["expires_at"], remote_expiry)

    def test_malformed_roster_map_does_not_block_publication(self):
        public, hosts = self.publish({}, roster=["invalid"])
        self.assertEqual(set(hosts), {"local"})
        self.assertFalse(public["notices"])


if __name__ == "__main__":
    unittest.main()

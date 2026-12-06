"""Human-readable relative ages retain IST wall-clock timestamps."""

from datetime import datetime, timedelta, timezone
import unittest
from unittest.mock import patch

import checker_status


FIXED_NOW = datetime(2026, 12, 6, 12, 0, 0, tzinfo=timezone.utc)


class FixedDateTime(datetime):
    @classmethod
    def now(cls, tz=None):
        return FIXED_NOW if tz is None else FIXED_NOW.astimezone(tz)


class StatusAgeFormattingTests(unittest.TestCase):
    def assert_age(self, seconds, expected):
        moment = FixedDateTime.fromtimestamp(
            (FIXED_NOW - timedelta(seconds=seconds)).timestamp(), timezone.utc,
        )
        with patch.object(checker_status, "datetime", FixedDateTime):
            result = checker_status.format_ist(moment)
        self.assertTrue(result.endswith(f"({expected})"), result)
        self.assertIn(" IST (", result)

    def test_seconds_only_below_one_minute(self):
        self.assert_age(0, "0 seconds ago")
        self.assert_age(1, "1 second ago")
        self.assert_age(59, "59 seconds ago")

    def test_minute_boundary_keeps_seconds(self):
        self.assert_age(60, "1 minute 0 seconds ago")
        self.assert_age(61, "1 minute 1 second ago")
        self.assert_age(3599, "59 minutes 59 seconds ago")

    def test_hour_boundary_and_long_ages_do_not_show_days(self):
        self.assert_age(3600, "1 hour 0 minutes 0 seconds ago")
        self.assert_age(3601, "1 hour 0 minutes 1 second ago")
        self.assert_age(45000, "12 hours 30 minutes 0 seconds ago")
        self.assert_age(100000, "27 hours 46 minutes 40 seconds ago")

    def test_future_timestamp_clamps_to_zero_age(self):
        moment = FixedDateTime.fromtimestamp(
            (FIXED_NOW + timedelta(minutes=1)).timestamp(), timezone.utc,
        )
        with patch.object(checker_status, "datetime", FixedDateTime):
            result = checker_status.format_ist(moment)
        self.assertTrue(result.endswith("(0 seconds ago)"), result)


if __name__ == "__main__":
    unittest.main()

"""Safe diagnostic logging for transient service failures."""

import unittest
from unittest.mock import patch

from runtime_control import log_operation_error


class FakeRpcError(Exception):
    def code(self):
        return "UNAVAILABLE"

    def details(self):
        return "upstream temporarily unavailable"


class ErrorLoggingTests(unittest.TestCase):
    def test_logs_context_rpc_details_and_trace_without_secrets(self):
        try:
            raise FakeRpcError(
                "DNS lookup failed; Authorization: Bearer bearer-secret "
                "api_key=api-secret https://service.test/path?token=url-secret"
            )
        except FakeRpcError as error:
            with self.assertLogs(level="WARNING") as captured:
                log_operation_error(
                    "Firestore heartbeat", error, feed="notices", attempt=2,
                    retry_in_seconds=10,
                )

        output = "\n".join(captured.output)
        self.assertIn("operation=Firestore heartbeat", output)
        self.assertIn("error_type=FakeRpcError", output)
        self.assertIn("rpc_code=UNAVAILABLE", output)
        self.assertIn("rpc_details=upstream temporarily unavailable", output)
        self.assertIn("feed=notices", output)
        self.assertIn("attempt=2", output)
        self.assertIn("trace=", output)
        for secret in ("bearer-secret", "api-secret", "url-secret"):
            self.assertNotIn(secret, output)

    def test_repeated_identical_errors_are_rate_limited_and_counted(self):
        error = FakeRpcError("repeated network error")
        with patch("runtime_control.time.monotonic", side_effect=(100, 101, 161)):
            with self.assertLogs(level="WARNING"):
                log_operation_error("mailbox read", error, mailbox="status")
            log_operation_error("mailbox read", error, mailbox="status")
            with self.assertLogs(level="WARNING") as captured:
                log_operation_error("mailbox read", error, mailbox="status")
        self.assertIn("repeats_suppressed_last_minute=1", captured.output[0])


if __name__ == "__main__":
    unittest.main()

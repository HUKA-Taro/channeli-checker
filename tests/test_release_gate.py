"""A failed, pending, unrelated or superseded run must never authorize publication."""
import unittest
import io
import json
from unittest.mock import patch

from tools.check_release_gate import approved_run
from tools.release_baseline import resolve_baseline


class ReleaseGateTests(unittest.TestCase):
    def run_record(self, **changes):
        timestamp = "2026-12-07T01:00:00Z" if changes.get("id", 1) == 1 else "2026-12-07T02:00:00Z"
        return {"head_sha": "candidate", "event": "push", "run_number": 1,
                "head_branch": "main",
                "id": 1, "path": ".github/workflows/checker-ci.yml",
                "run_started_at": timestamp, "updated_at": timestamp,
                "run_attempt": 1, "status": "completed", "conclusion": "success",
                "html_url": "https://example.invalid/run", **changes}

    def test_requires_exact_commit_and_rejects_pr_merge_runs(self):
        for record in (self.run_record(head_sha="other"), self.run_record(event="pull_request"),
                       self.run_record(path=".github/workflows/unrelated.yml"),
                       self.run_record(head_branch="codex/fix"),
                       self.run_record(head_branch="v1.1.12")):
            with self.subTest(record=record), self.assertRaises(ValueError):
                approved_run("candidate", [record])

    def test_latest_failed_pending_cancelled_or_skipped_run_blocks_older_success(self):
        for status, conclusion in (("queued", None), ("in_progress", None),
                                   ("completed", "failure"), ("completed", "cancelled"),
                                   ("completed", "skipped")):
            with self.subTest(status=status, conclusion=conclusion), self.assertRaises(ValueError):
                approved_run("candidate", [self.run_record(), self.run_record(
                    id=2, run_number=2, status=status, conclusion=conclusion,
                )])

    def test_successful_newest_attempt_passes(self):
        latest = self.run_record(run_attempt=2)
        self.assertIs(approved_run("candidate", [
            self.run_record(conclusion="failure"), latest,
        ]), latest)

    def test_manual_qualification_is_accepted_and_orders_across_runs(self):
        latest = self.run_record(id=2, run_number=1, event="workflow_dispatch")
        self.assertIs(approved_run("candidate", [
            self.run_record(run_number=99, conclusion="failure"), latest,
        ]), latest)

    def test_later_failed_rerun_of_older_id_blocks_newer_created_success(self):
        rerun = self.run_record(run_attempt=2, conclusion="failure",
                                run_started_at="2026-12-07T03:00:00Z",
                                updated_at="2026-12-07T03:01:00Z")
        with self.assertRaises(ValueError):
            approved_run("candidate", [rerun, self.run_record(id=2)])

    def test_pending_older_id_blocks_a_successful_run(self):
        with self.assertRaises(ValueError):
            approved_run("candidate", [self.run_record(status="queued", conclusion=None),
                                       self.run_record(id=2)])

    def test_explicit_baseline_requires_a_published_stable_release(self):
        release = {"tag_name": "v1.1.11", "draft": False, "prerelease": False,
                   "published_at": "2026-12-07T01:00:00Z"}
        for changes in ({"draft": True}, {"prerelease": True}, {"published_at": None},
                        {"tag_name": "v1.1.12"}):
            with self.subTest(changes=changes), patch("tools.release_baseline.urlopen", return_value=io.BytesIO(
                json.dumps({**release, **changes}).encode()
            )), patch("tools.release_baseline.subprocess.run") as fetch:
                with self.assertRaises(ValueError):
                    resolve_baseline("v1.1.11")
                fetch.assert_not_called()

    def test_baseline_fetch_uses_available_github_token(self):
        release = {"tag_name": "v1.1.11", "draft": False, "prerelease": False,
                   "published_at": "2026-12-07T01:00:00Z"}
        with patch.dict("os.environ", {"GITHUB_TOKEN": "test-token"}), \
                patch("tools.release_baseline.urlopen", return_value=io.BytesIO(
                    json.dumps(release).encode()
                )) as urlopen, \
                patch("tools.release_baseline.subprocess.run") as fetch, \
                patch("tools.release_baseline.subprocess.check_output", return_value="a" * 40):
            self.assertEqual(resolve_baseline("v1.1.11"), "v1.1.11")
        request = urlopen.call_args.args[0]
        self.assertEqual(request.get_header("Authorization"), "Bearer test-token")
        fetch.assert_called_once()

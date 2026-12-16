"""Opt-in Linux release qualification using real Checker processes and Git updates.

Run only inside the disposable Firestore emulator (see the root README).
Successful updates retain production observation times, including five minutes
after the installed bootstrap restarts. No production sources are modified.
"""
import argparse
import base64
from datetime import datetime, timezone
import io
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit
from uuid import uuid4
import zipfile

ROOT = Path(__file__).resolve().parents[2]
HISTORY = Path(os.environ.get("CHECKER_HISTORY", str(ROOT)))
FEEDS = ("notices", "placement_company", "internship_company")
TOPICS = {"noticeboard_v2_alerts", "placement_v2_alerts", "placement_v2_internship_alerts"}


def product_files(root):
    """Include product packages while excluding tests, tools and private state."""
    ignored = {".git", ".venv", ".local-checker", "__pycache__", "tests", "tools"}
    paths = []
    for directory, folders, files in os.walk(root):
        folders[:] = [name for name in folders if name not in ignored and not name.startswith(".qualification")]
        for name in files:
            if name.endswith(".py") or Path(directory) == root and name == "requirements.txt":
                paths.append((Path(directory) / name).relative_to(root))
    return paths


def git(root, *args):
    return subprocess.check_output(
        ["git", "-c", "core.hooksPath=/dev/null", *args], cwd=root,
        text=True, stderr=subprocess.STDOUT, timeout=120,
    ).strip()


class Services:
    """Ideal upstream responses, with an audit of every request and FCM payload."""
    def __init__(self):
        self.lock = threading.Lock()
        self.latest = ""
        self.revision = 1
        self.requests = []
        self.pushes = []
        self.errors = []
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def reply(self, status, value):
                data = json.dumps(value).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                with owner.lock:
                    if self.path != "/fcm":
                        owner.errors.append(f"Unexpected POST: {self.path}")
                        self.reply(400, {})
                        return
                    owner.pushes.append(body["message"])
                self.reply(200, {"name": "projects/demo-checker-ci/messages/test"})

            def do_GET(self):
                query = parse_qs(urlsplit(self.path).query)
                url = query.get("url", [""])[0]
                with owner.lock:
                    owner.requests.append(url)
                    revision, latest = owner.revision, owner.latest
                if url == "https://api.github.com/repos/HUKA-Taro/channeli-checker/releases/latest":
                    self.reply(200, {"tag_name": latest, "draft": False, "prerelease": False})
                elif url == "https://channeli.in/api/noticeboard/new/?page=1":
                    self.reply(200, {"results": [{"id": 1, "title": f"Notice {revision}"}]})
                elif re.fullmatch(r"https://results\.channeli\.in/\d{4}/(placement|internship)/company/index\.json", url):
                    self.reply(200, [{"companyId": 1, "companyName": f"Company {revision}"}])
                elif re.fullmatch(r"https://api\.github\.com/repos/HUKA-Taro/(noticeboard_v2|placement_v2)/releases/latest", url):
                    repo = url.split("/repos/")[1].split("/releases/")[0]
                    self.reply(200, {
                        "tag_name": "v1.0.0", "draft": False, "prerelease": False,
                        "assets": [{"name": "test.apk", "size": 1, "state": "uploaded",
                                    "digest": "sha256:" + "a" * 64,
                                    "browser_download_url": f"https://github.com/{repo}/releases/download/v1.0.0/test.apk"}],
                    })
                elif re.fullmatch(r"https://raw\.githubusercontent\.com/HUKA-Taro/(noticeboard_v2|placement_v2)/v1\.0\.0/pubspec\.yaml", url):
                    data = b"version: 1.0.0+1\n"
                    self.send_response(200)
                    self.send_header("Content-Length", str(len(data)))
                    self.end_headers()
                    self.wfile.write(data)
                else:
                    with owner.lock:
                        owner.errors.append(f"Unexpected GET: {url}")
                    self.reply(400, {"error": "Unexpected Checker request"})

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *_):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=10)

    @property
    def url(self):
        return f"http://127.0.0.1:{self.server.server_port}"


class ReleaseQualification(unittest.TestCase):
    def setUp(self):
        from google.cloud.firestore import Client
        from google.oauth2.service_account import Credentials
        self.directory = Path(tempfile.mkdtemp(prefix="checker-qualification-"))
        self.addCleanup(self.cleanup)
        self.process = None
        self.output = None
        self.state = self.directory / "state"
        self.state.mkdir()
        self.snapshot_marker = uuid4().hex
        (self.state / "poll-state.json").write_text(json.dumps({
            "qualification_marker": self.snapshot_marker, "feeds": {},
        }))
        self.persisted_settings = {"interval": 7, "feeds": {f: True for f in FEEDS},
                                   "feed_intervals": {}}
        (self.state / "settings.json").write_text(json.dumps(self.persisted_settings))
        self.origin = self.directory / "origin"
        self.origin.mkdir()
        self.installed = self.directory / "installed"
        self.key = self.directory / "key.json"
        self.key.write_bytes(Path(os.environ["FIREBASE_TEST_KEY"]).read_bytes())
        self.key.chmod(0o600)
        self.services = Services()
        self.services.__enter__()
        self.baseline = os.environ["CHECKER_BASELINE"]
        self.version = 0
        git(self.origin, "init", "-b", "main")
        git(self.origin, "config", "user.name", "Isolated lifecycle test")
        git(self.origin, "config", "user.email", "test@example.invalid")
        for name in git(HISTORY, "ls-tree", "-r", "--name-only", self.baseline).splitlines():
            if ((name.endswith(".py") and Path(name).parts[0] not in {"tests", "tools"})
                    or name == "requirements.txt"):
                data = subprocess.check_output(["git", "show", f"{self.baseline}:{name}"], cwd=HISTORY)
                (self.origin / name).parent.mkdir(parents=True, exist_ok=True)
                (self.origin / name).write_bytes(data)
        git(self.origin, "add", ".")
        git(self.origin, "commit", "-m", "Published baseline snapshot")
        git(self.origin, "tag", self.baseline)
        git(self.directory, "clone", str(self.origin), str(self.installed))
        self.services.latest = self.baseline
        self.env = {
            **os.environ, "CHECKER_RUNTIME_DIR": str(self.state),
            "CHECKER_SOURCE_ROOT": str(self.installed),
            "CHECKER_LIFECYCLE_URL": self.services.url,
            "PYTHONPATH": str(Path(__file__).parent),
            "GIT_CONFIG_COUNT": "1",
            "GIT_CONFIG_KEY_0": f"url.{self.origin.as_posix()}.insteadOf",
            "GIT_CONFIG_VALUE_0": "https://github.com/HUKA-Taro/channeli-checker.git",
            "GIT_ALLOW_PROTOCOL": "file", "GIT_TERMINAL_PROMPT": "0",
            "PYTHONUNBUFFERED": "1",
        }
        # Do not let the CI runner's installed dependencies hide accidental new
        # imports in the fixed bootstrap or supervisor interpreter.
        launcher_env = self.directory / "launcher-environment"
        subprocess.run([sys.executable, "-m", "venv", "--without-pip", str(launcher_env)],
                       check=True, timeout=120)
        self.launch_python = launcher_env / "bin" / "python"
        self.client = Client(
            project="demo-checker-ci", database="checker-status",
            credentials=Credentials.from_service_account_file(str(self.key)),
        )
        # This job owns the disposable emulator. Clear prior integration-test commands.
        for name in ("status", "settings", "stats", "worker", "logs", "update"):
            self.ref(name).set({})
        self.start()
        self.wait("published baseline starts and polls", self.healthy, timeout=720)
        self.persisted_feeds = self.snapshot_contents()

    def cleanup(self):
        self.stop()
        if hasattr(self, "client"):
            self.client.close()
        if hasattr(self, "services"):
            self.services.__exit__()
        destination = os.environ.get("CHECKER_QUALIFICATION_ARTIFACTS")
        if destination:
            target = Path(destination) / self._testMethodName
            target.mkdir(parents=True, exist_ok=True)
            for pattern in ("*.log*", "*-status.json", "runtime.json", "*health.json", "*confirmation.json"):
                for path in self.state.glob(pattern):
                    shutil.copy2(path, target / path.name)
            (target / "requests.json").write_text(json.dumps({
                "requests": self.services.requests, "pushes": self.services.pushes,
                "errors": self.services.errors,
            }, indent=2))
        shutil.rmtree(self.directory)

    def read(self, name):
        try:
            return json.loads((self.state / name).read_text())
        except (FileNotFoundError, ValueError):
            return {}

    def wait(self, description, predicate, timeout=120):
        print(f"CHECK: {description}", flush=True)
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            value = predicate()
            if value:
                return value
            if self.process is not None and self.process.poll() is not None:
                self.fail(f"Bootstrap exited unexpectedly: {self.process.returncode}; {description}")
            time.sleep(1)
        self.fail(f"Timed out: {description}; update={self.read('update-status.json')}")

    def start(self):
        self.output = (self.state / "console.log").open("ab")
        self.process = subprocess.Popen(
            [str(self.launch_python), str(self.installed / "run_homelab.py"), str(self.key)],
            cwd=self.installed, env=self.env, stdout=self.output,
            stderr=subprocess.STDOUT, start_new_session=True,
        )

    def stop(self):
        if self.process is not None:
            if self.process.poll() is None:
                os.killpg(self.process.pid, signal.SIGTERM)
                try:
                    self.process.wait(timeout=150)
                except subprocess.TimeoutExpired:
                    os.killpg(self.process.pid, signal.SIGKILL)
                    self.process.wait(timeout=30)
            self.process = None
        if self.output is not None:
            self.output.close()
            self.output = None

    def healthy(self, since=None):
        worker = self.read("worker-health.json")
        heartbeat = self.read("firestore-heartbeat.json")
        try:
            os.kill(worker["pid"], 0)
        except (KeyError, ProcessLookupError):
            return False
        config = self.read("settings.json")
        freshness = max(300, config.get("interval", 5) + 120)
        for feed in FEEDS:
            if config.get("feeds", {}).get(feed, True) is False:
                continue
            info = worker.get("feeds", {}).get(feed, {})
            try:
                stamp = datetime.fromisoformat(info["checked_at"])
                if stamp.tzinfo is None:
                    stamp = stamp.replace(tzinfo=timezone.utc)
                checked = stamp.timestamp()
            except (KeyError, TypeError, ValueError):
                return False
            if (info.get("consecutive_failures", 0) != 0
                    or not 0 <= time.time() - checked <= freshness
                    or (since is not None and checked <= since)):
                return False
        return (worker.get("cycles", 0) >= 2
                and time.time() - worker.get("last_cycle_at", 0) < 30
                and heartbeat.get("pid") == worker.get("pid")
                and 0 <= time.time() - heartbeat.get("at", 0) < 60)

    def assert_persistence(self):
        saved_settings = self.read("settings.json")
        expected_settings = dict(self.persisted_settings)
        # v1.2 adds a compatibility marker to the shared settings mirror. It
        # must not affect whether the user-facing polling settings persisted.
        saved_marker = saved_settings.pop("feed_intervals_sidecar", None)
        expected_settings.pop("feed_intervals_sidecar", None)
        if saved_marker is not None:
            self.assertIs(saved_marker, True)
        self.assertEqual(saved_settings, expected_settings)
        snapshot = self.read("poll-state.json")
        self.assertEqual(snapshot.get("qualification_marker"), self.snapshot_marker,
                         "The original snapshot was lost or silently re-baselined")
        self.assertEqual(self.snapshot_contents(), self.persisted_feeds,
                         "Saved records, URLs or accepted-push timestamps changed unexpectedly")

    def snapshot_contents(self):
        snapshot = self.read("poll-state.json")
        result = {}
        for feed in FEEDS:
            saved = snapshot.get("feeds", {}).get(feed, {})
            records = saved.get("records")
            if isinstance(records, dict):
                # New Checker builds backfill display labels onto existing result
                # hashes so future removal alerts can name the removed entries.
                # Compare stable record content here; label enrichment is an
                # intentional snapshot migration, not data loss or a new result.
                records = {
                    key: ({field: value for field, value in record.items()
                           if field != "label"} if isinstance(record, dict) else record)
                    for key, record in records.items()
                }
            result[feed] = {
                "records": records,
                "url": saved.get("url"),
                "last_push_accepted": saved.get("last_push_accepted"),
            }
        return result

    def ref(self, name):
        return self.client.document(f"checker_status/homelab_control/mailboxes/{name}")

    def command(self, name, action, **fields):
        from google.cloud.firestore import SERVER_TIMESTAMP
        token = uuid4().hex
        ref = self.ref(name)
        ref.set({"request_id": token, "requested_at": SERVER_TIMESTAMP,
                 "state": "pending", "action": action, **fields})
        doc = self.wait(f"{name} mailbox response", lambda: (
            value if (value := ref.get(timeout=5).to_dict()).get("state") in {"complete", "failed"}
            and value.get("request_id") == token else None
        ))
        self.assertEqual(doc["state"], "complete", doc)
        return doc

    def candidate(self, mutate=None, bootstrap=False):
        # Every candidate is the exact current working product sources, not test stubs.
        # Remove the previous tracked tree first: overlaying files would retain
        # removed modules and could conceal a broken import in the real release.
        git(self.origin, "rm", "-r", "--ignore-unmatch", ".")
        for relative in product_files(ROOT):
            target = self.origin / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(ROOT / relative, target)
        # A runtime-only fixture retains the installed launcher byte for byte.
        if not bootstrap:
            shutil.copy2(self.installed / "run_homelab.py", self.origin / "run_homelab.py")
        else:
            with (self.origin / "run_homelab.py").open("a") as stream:
                stream.write(f"\n# Isolated bootstrap update fixture {self.version + 1}.\n")
        if mutate:
            mutate(self.origin)
        self.version += 1
        tag = f"v999.0.{self.version}"
        git(self.origin, "add", "-A")
        git(self.origin, "commit", "--allow-empty", "-m", f"Candidate {tag}")
        git(self.origin, "tag", tag)
        self.services.latest = tag
        return tag

    def update(self):
        previous_at = self.read("update-status.json").get("at")
        self.command("update", "update")
        self.wait("a fresh update check executes", lambda: (
            self.read("update-status.json").get("at") != previous_at
        ), timeout=180)

    def test_feed_interval_sidecar_survives_runtime_rollback_and_retry(self):
        expected = {
            "notices": 60,
            "placement_company": 30,
            "internship_company": 15,
        }
        (self.state / "settings.json").write_text(json.dumps({
            "interval": max(expected.values()),
            "feeds": {feed: True for feed in FEEDS},
            "feed_intervals": expected,
            "feed_intervals_sidecar": True,
        }))
        sidecar_path = self.state / "feed-intervals.json"
        sidecar_path.write_text(json.dumps({
            "schema_version": 1, "default_interval": 5,
            "feed_intervals": expected,
        }))

        def missing_import(path):
            with (path / "poller.py").open("a") as stream:
                stream.write("\nimport checker_rollback_test_missing_import\n")

        failed_tag = self.candidate(mutate=missing_import)
        self.update()
        failed_path = str(self.state / "releases" / git(self.origin, "rev-parse", failed_tag))
        self.wait("failed candidate rolls back to the published baseline", lambda: (
            self.read("rejected-release.json").get("path") == failed_path
            and self.read("update-status.json").get("state") in {"rolled_back", "failed"}
            and self.read("runtime.json").get("runtime_version") == self.baseline
            and self.healthy()
        ), timeout=900)
        self.assertEqual(json.loads(sidecar_path.read_text())["feed_intervals"], expected)
        self.assertEqual(self.read("settings.json")["interval"], max(expected.values()))
        self.assertEqual(self.read("rejected-release.json").get("path"), failed_path)

        # The current runtime must preserve per-feed settings when settings are
        # rewritten after rollback; this test no longer simulates legacy clients.
        self.command("settings", "settings", interval=5,
                     feeds={feed: True for feed in FEEDS},
                     feed_intervals=expected)
        self.assertIs(self.read("settings.json").get("feed_intervals_sidecar"), True)
        self.assertEqual(json.loads(sidecar_path.read_text())["feed_intervals"], expected)

        retry_tag = self.candidate()
        self.update()
        self.wait("re-upgraded runtime reloads the preserved sidecar", lambda: (
            self.read("runtime.json").get("runtime_version") == retry_tag and self.healthy()
            and self.read("settings.json").get("feed_intervals") == expected
        ), timeout=900)

    def test_worker_features(self):
        self.assertEqual(self.services.pushes, [], "Startup must baseline without alerts")
        runtime_tag = self.candidate()
        self.update()
        self.wait("runtime-only candidate polls", lambda: (
            self.read("runtime.json").get("runtime_version") == runtime_tag and self.healthy()
        ), timeout=720)
        self.assertEqual(len(self.services.pushes), 0, "Upgrade must preserve the baseline")
        self.assert_persistence()

        # Actual Channel i change -> real worker diff -> Firebase SDK serialization.
        self.services.revision = 2
        self.wait("one notification per changed feed", lambda: len(self.services.pushes) >= 3)
        self.assertEqual({p["topic"] for p in self.services.pushes}, TOPICS)
        self.assertEqual(len(self.services.pushes), 3)
        for push in self.services.pushes:
            self.assertTrue(all(isinstance(v, str) for v in push["data"].values()))
            self.assertEqual(push["android"]["priority"], "high")
        self.wait("changed records are committed to every feed snapshot", lambda: all(
            self.snapshot_contents()[feed]["records"] != self.persisted_feeds[feed]["records"]
            and self.snapshot_contents()[feed]["last_push_accepted"] for feed in FEEDS
        ))
        self.persisted_feeds = self.snapshot_contents()

        # Settings execute in the real worker and persist through later updates.
        self.command("settings", "settings", interval=1, feeds={f: False for f in FEEDS})
        time.sleep(7)  # Drain any in-flight cycle before taking the request count.
        before = len([u for u in self.services.requests if "channeli.in/" in u])
        time.sleep(7)
        self.assertEqual(len([u for u in self.services.requests if "channeli.in/" in u]), before)
        resumed_at = time.time()
        self.command("settings", "settings", interval=5, feeds={f: True for f in FEEDS})
        self.wait("every enabled feed succeeds after re-enabling", lambda: self.healthy(since=resumed_at))
        old_pid = self.read("worker-health.json")["pid"]
        self.command("worker", "restart_worker")
        self.wait("worker restarts and resumes", lambda: (
            self.read("worker-health.json").get("pid") != old_pid and self.healthy()
        ), timeout=180)
        self.assertEqual(len(self.services.pushes), 3, "Unchanged feeds must not alert again")
        old_pid = self.read("worker-health.json")["pid"]
        os.kill(old_pid, signal.SIGKILL)
        self.wait("supervisor recovers an abruptly killed worker", lambda: (
            self.read("worker-health.json").get("pid") != old_pid and self.healthy()
        ), timeout=180)
        stats = self.command("stats", "stats")["result"]
        self.assertEqual(stats["settings"]["interval"], 5)
        self.assertEqual(stats["runtime"]["runtime_version"], runtime_tag)
        status = self.command("status", "status")
        self.assertTrue(status["managed"])
        for mode in ("recent", "all"):
            logs = self.command("logs", "logs", range=mode)["result"]
            encoded = "".join(self.ref("logs").collection("chunks").document(f"{i:04d}")
                              .get(timeout=5).to_dict()["data"] for i in range(logs["chunks"]))
            with zipfile.ZipFile(io.BytesIO(base64.b64decode(encoded))) as archive:
                self.assertIsNone(archive.testzip())
                self.assertTrue(archive.namelist())
                self.assertTrue(all(name.endswith(".log") for name in archive.namelist()))

    def test_candidate_failures_and_runtime_rollback(self):
        runtime_tag = self.candidate()
        self.update()
        self.wait("valid runtime candidate polls", lambda: (
            self.read("runtime.json").get("runtime_version") == runtime_tag and self.healthy()
        ), timeout=720)

        # Fail before selection: real staging must leave the healthy runtime running.
        for label, mutate in (
            ("syntax error", lambda p: (p / "poller.py").write_text("invalid syntax !!!\n")),
            ("missing required file", lambda p: (p / "run_local.py").unlink()),
            ("dependency install failure", lambda p: (p / "requirements.txt").write_text(
                "checker-deliberately-nonexistent-package==0.0.0\n")),
        ):
            self.candidate(mutate)
            self.update()
            self.wait(f"reject {label}", lambda: self.read("update-status.json").get("state") == "failed", timeout=720)
            self.assertEqual(self.read("runtime.json")["runtime_version"], runtime_tag)
            self.assertTrue(self.healthy())

        # Syntax-valid missing runtime import: prove watchdog -> rollback with real processes.
        def missing_import(path):
            with (path / "poller.py").open("a") as stream:
                stream.write("\nimport checker_deliberately_missing_dependency\n")
        broken_tag = self.candidate(missing_import)
        broken_path = str(self.state / "releases" / git(self.origin, "rev-parse", broken_tag))
        self.update()
        self.wait("broken runtime selected for startup", lambda: (
            self.read("runtime.json").get("runtime_version") == broken_tag
        ), timeout=720)
        self.wait("missing runtime import rolls back without intervention", lambda: (
            self.read("runtime.json").get("runtime_version") == runtime_tag and self.healthy()
            and self.read("rejected-release.json").get("path") == broken_path
        ), timeout=900)
        self.assertIn("Rolled back", (self.state / "bootstrap.log").read_text())

    def test_bootstrap_failures_and_recovery(self):
        runtime_tag = self.candidate()
        self.update()
        self.wait("valid runtime candidate polls", lambda: (
            self.read("runtime.json").get("runtime_version") == runtime_tag and self.healthy()
        ), timeout=720)

        # A bootstrap import failure must also restore the active runtime automatically.
        def broken_bootstrap(path):
            target = path / "run_homelab.py"
            target.write_text("import checker_deliberately_missing_dependency\n" + target.read_text())
        broken_tag = self.candidate(broken_bootstrap, bootstrap=True)
        broken_path = str(self.state / "releases" / git(self.origin, "rev-parse", broken_tag))
        self.update()
        self.wait("broken bootstrap candidate rolls back", lambda: (
            self.read("rejected-release.json").get("path") == broken_path
            and self.read("runtime.json").get("runtime_version") == runtime_tag and self.healthy()
        ), timeout=900)

        # Kill the candidate launcher after its actual worker starts. Its child
        # supervisor must notice loss of ownership and release the polling lock.
        crash_tag = self.candidate(bootstrap=True)
        crash_path = str(self.state / "releases" / git(self.origin, "rev-parse", crash_tag))
        self.update()
        candidate_pid = self.wait("candidate starts its supervised worker", lambda: (
            self.read("bootstrap-transition.json").get("candidate_pid")
            if self.read("runtime.json").get("runtime_version") == crash_tag
            and self.read("worker-health.json").get("cycles", 0) >= 1 else None
        ), timeout=900)
        os.kill(candidate_pid, signal.SIGKILL)
        self.wait("previous runtime resumes after candidate bootstrap death", lambda: (
            self.read("rejected-release.json").get("path") == crash_path
            and self.read("runtime.json").get("runtime_version") == runtime_tag and self.healthy()
        ), timeout=240)

    def test_bootstrap_promotion_and_installed_restart(self):
        self.assertEqual(self.services.pushes, [], "Startup must baseline without alerts")
        runtime_tag = self.candidate()
        self.update()
        self.wait("runtime-only candidate polls", lambda: (
            self.read("runtime.json").get("runtime_version") == runtime_tag and self.healthy()
        ), timeout=720)
        self.assertEqual(len(self.services.pushes), 0, "Upgrade must preserve the baseline")
        self.assert_persistence()

        # Finally perform a healthy bootstrap replacement, then emulate the service
        # manager restarting exactly the installed entry point after clean exit.
        old_launcher = (self.installed / "run_homelab.py").read_bytes()
        self.persisted_settings = {"interval": 7, "feeds": {
            "notices": True, "placement_company": True, "internship_company": False,
        }, "feed_intervals": {}}
        self.command("settings", "settings", **self.persisted_settings)
        self.assert_persistence()
        bootstrap_tag = self.candidate(bootstrap=True)
        self.update()
        self.wait("bootstrap handoff commits", lambda: (
            self.read("update-status.json").get("state") == "awaiting_restart_confirmation"
        ), timeout=900)
        self.assertEqual(self.process.wait(timeout=150), 0)
        self.stop()
        self.assertEqual((self.state / "bootstrap-backup.py").read_bytes(), old_launcher)
        self.assertEqual(len(list(self.state.glob("bootstrap-backup*"))), 1)
        self.assertNotEqual((self.installed / "run_homelab.py").read_bytes(), old_launcher)
        self.start()
        self.wait("five-minute installed restart confirmation", lambda: (
            self.read("update-status.json").get("state") == "complete"
            and self.read("update-status.json").get("version") == bootstrap_tag and self.healthy()
        ), timeout=900)
        self.assertFalse((self.state / "restart-confirmation.json").exists())
        meta = self.read("runtime.json")
        self.assertEqual(meta["runtime_version"], bootstrap_tag)
        self.assertEqual(meta["bootstrap_version"], bootstrap_tag)
        self.assert_persistence()
        self.assertEqual(self.services.errors, [], "Checker made an unexpected external request")

    def test_bootstrap_backup_rotation(self):
        first = self.candidate(bootstrap=True)
        self.update()
        self.wait("first bootstrap handoff commits", lambda: (
            self.read("update-status.json").get("state") == "awaiting_restart_confirmation"
        ), timeout=900)
        self.assertEqual(self.process.wait(timeout=150), 0)
        self.stop()
        first_launcher = (self.installed / "run_homelab.py").read_bytes()
        self.assertNotEqual(first_launcher, (self.state / "bootstrap-backup.py").read_bytes())
        self.start()
        self.wait("first installed bootstrap confirms", lambda: (
            self.read("update-status.json").get("state") == "complete"
            and self.read("update-status.json").get("version") == first and self.healthy()
        ), timeout=900)

        second = self.candidate(bootstrap=True)
        self.update()
        self.wait("second bootstrap handoff commits", lambda: (
            self.read("update-status.json").get("state") == "awaiting_restart_confirmation"
        ), timeout=900)
        self.assertEqual(self.process.wait(timeout=150), 0)
        self.stop()
        self.assertEqual((self.state / "bootstrap-backup.py").read_bytes(), first_launcher)
        self.assertEqual(len(list(self.state.glob("bootstrap-backup*"))), 1)
        self.assertNotEqual((self.installed / "run_homelab.py").read_bytes(), first_launcher)

    def test_bootstrap_supervisor_recovery_and_runtime_upgrade(self):
        bootstrap_tag = self.candidate(bootstrap=True)
        self.update()
        self.wait("bootstrap handoff commits", lambda: (
            self.read("update-status.json").get("state") == "awaiting_restart_confirmation"
        ), timeout=900)
        self.assertEqual(self.process.wait(timeout=150), 0)
        self.stop()
        self.start()
        self.wait("installed bootstrap confirms", lambda: (
            self.read("update-status.json").get("state") == "complete"
            and self.read("update-status.json").get("version") == bootstrap_tag and self.healthy()
        ), timeout=900)
        # This must run after installing the proposed bootstrap: the initial
        # runtime-only scenarios deliberately use the published launcher's code.
        old_supervisor = self.read("supervisor-ready.json")["pid"]
        old_worker = self.read("worker-health.json")["pid"]
        os.kill(old_supervisor, signal.SIGKILL)
        self.wait("new bootstrap cleans a dead supervisor's orphan worker", lambda: (
            self.read("supervisor-ready.json").get("pid") != old_supervisor
            and self.read("worker-health.json").get("pid") != old_worker and self.healthy()
        ), timeout=240)
        self.assert_persistence()
        runtime_tag = self.candidate()
        self.update()
        self.wait("new bootstrap validates a runtime-only update", lambda: (
            self.read("runtime.json").get("runtime_version") == runtime_tag
            and not (self.state / "runtime-validation.json").exists() and self.healthy()
        ), timeout=900)
        self.assertEqual(self.read("runtime.json")["bootstrap_version"], bootstrap_tag)
        self.assert_persistence()
        self.assertEqual(self.services.pushes, [])
        self.assertEqual(self.services.errors, [], "Checker made an unexpected external request")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scenario", default="all", choices=(
        "all", "sidecar", "worker-features", "candidate-failures",
        "bootstrap-failures", "bootstrap-promotion", "bootstrap-backup-rotation",
        "bootstrap-supervisor-recovery", "upgrade-recovery",
    ))
    args = parser.parse_args()
    if sys.platform != "linux":
        parser.error("Full lifecycle qualification requires Linux (or the supplied Docker image)")
    host = os.environ.get("FIRESTORE_EMULATOR_HOST", "")
    if host not in {"127.0.0.1:8080", "localhost:8080"}:
        parser.error("Requires the local emulator at 127.0.0.1:8080")
    if not os.environ.get("CHECKER_BASELINE") or not os.environ.get("FIREBASE_TEST_KEY"):
        parser.error("Set CHECKER_BASELINE and FIREBASE_TEST_KEY first")
    key = json.loads(Path(os.environ["FIREBASE_TEST_KEY"]).read_text())
    if key.get("project_id") != "demo-checker-ci":
        parser.error("Only the disposable demo-checker-ci credential is accepted")
    methods = {
        "sidecar": "test_feed_interval_sidecar_survives_runtime_rollback_and_retry",
        "worker-features": "test_worker_features",
        "candidate-failures": "test_candidate_failures_and_runtime_rollback",
        "bootstrap-failures": "test_bootstrap_failures_and_recovery",
        "bootstrap-promotion": "test_bootstrap_promotion_and_installed_restart",
        "bootstrap-backup-rotation": "test_bootstrap_backup_rotation",
        "bootstrap-supervisor-recovery": "test_bootstrap_supervisor_recovery_and_runtime_upgrade",
        "upgrade-recovery": "test_bootstrap_promotion_and_installed_restart",
    }
    suite = (unittest.defaultTestLoader.loadTestsFromTestCase(ReleaseQualification)
             if args.scenario == "all" else
             unittest.TestSuite([ReleaseQualification(methods[args.scenario])]))
    return 0 if unittest.TextTestRunner(verbosity=2).run(suite).wasSuccessful() else 1


if __name__ == "__main__":
    raise SystemExit(main())

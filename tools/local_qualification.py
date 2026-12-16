"""Run the same checks as CI in the supplied disposable Linux container.

The candidate sources are copied by Dockerfile. Only Git history is supplied
read-only; no live state or Firebase keys are needed or mounted.
"""
import argparse
import os
from pathlib import Path
import subprocess
import sys

from prepare_emulator import prepare


def run(*args, **kwargs):
    subprocess.run(list(args), check=True, **kwargs)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", required=True, help="Published stable tag available in /history")
    args = parser.parse_args()
    if sys.platform != "linux":
        parser.error("Use Linux or the supplied Docker image")
    root = Path(__file__).resolve().parents[1]
    os.chdir(root)
    # Never mutate the mounted repository. Copy history into the disposable image.
    run("git", "-c", "safe.directory=/history", "clone", "--no-checkout",
        "--no-hardlinks", "/history", "/tmp/checker-history")
    run("git", "-C", "/tmp/checker-history", "rev-parse", f"{args.baseline}^{{commit}}")
    os.environ["CHECKER_HISTORY"] = "/tmp/checker-history"
    run(sys.executable, "-m", "pip", "check")
    run(sys.executable, "-m", "compileall", "-q", ".")
    run(sys.executable, "-c", "import app_versions, bootstrap_updater, checker_status, poller, "
        "remote_commands, run_homelab, run_local, runtime_control, runtime_supervisor")
    run(sys.executable, "-m", "unittest", "discover", "-s", "tests", "-v")
    directory = root / ".qualification" / "emulator"
    prepare(directory)
    os.environ.update({
        "FIRESTORE_EMULATOR_HOST": "127.0.0.1:8080", "GCLOUD_PROJECT": "demo-checker-ci",
        "FIREBASE_AUTH_EMULATOR_HOST": "127.0.0.1:9099",
        "FIREBASE_TEST_KEY": str(directory / "service-account.json"),
        "CHECKER_BASELINE": args.baseline,
        "CHECKER_QUALIFICATION_ARTIFACTS": str(root / ".qualification" / "artifacts"),
    })
    run("firebase", "emulators:exec", "--project", "demo-checker-ci", "--only", "firestore,auth",
        "--config", str(directory / "firebase.json"), "python tools/qualify_release.py")


if __name__ == "__main__":
    main()

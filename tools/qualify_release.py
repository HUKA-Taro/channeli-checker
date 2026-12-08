"""Run one isolated Firestore or Linux release qualification scenario."""
import argparse
from pathlib import Path
import subprocess
import sys


if __name__ == "__main__":
    root = Path(__file__).resolve().parents[1]
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scenario", nargs="?", default="all", choices=(
        "all", "firestore-contracts", "sidecar-rollback", "worker-features",
        "candidate-failures", "bootstrap-failures", "bootstrap-promotion",
        "bootstrap-backup-rotation", "bootstrap-supervisor-recovery", "upgrade-recovery",
    ))
    args = parser.parse_args()
    if args.scenario in {"all", "firestore-contracts"}:
        subprocess.run([
            sys.executable, "-m", "unittest", "discover", "-s", "tests",
            "-p", "test_firestore_emulator.py", "-v",
        ], cwd=root, check=True)
    if args.scenario == "all":
        for scenario in ("sidecar", "worker-features", "candidate-failures",
                         "bootstrap-failures", "bootstrap-promotion",
                         "bootstrap-backup-rotation", "bootstrap-supervisor-recovery"):
            subprocess.run([sys.executable, "tests/lifecycle/qualify.py", "--scenario", scenario],
                           cwd=root, check=True)
    elif args.scenario != "firestore-contracts":
        subprocess.run([
            sys.executable, "tests/lifecycle/qualify.py", "--scenario",
            {"sidecar-rollback": "sidecar", "upgrade-recovery": "bootstrap-promotion"}.get(
                args.scenario, args.scenario
            ),
        ], cwd=root, check=True)

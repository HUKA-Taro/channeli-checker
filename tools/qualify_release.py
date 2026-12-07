"""Run emulator contracts followed by the Linux process/update qualification."""
from pathlib import Path
import subprocess
import sys


if __name__ == "__main__":
    root = Path(__file__).resolve().parents[1]
    subprocess.run([
        sys.executable, "-m", "unittest", "discover", "-s", "tests",
        "-p", "test_firestore_emulator.py", "-v",
    ], cwd=root, check=True)
    subprocess.run([
        sys.executable, "tests/lifecycle/qualify.py",
    ], cwd=root, check=True)

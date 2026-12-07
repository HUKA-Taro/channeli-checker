"""Read-only prepublication check for a proposed commit/tag's Checker CI result.

This cannot stop a repository owner publishing manually. It exits nonzero unless
the newest matching Checker CI run succeeded for the exact proposed commit.
"""
import argparse
from datetime import datetime
import json
import os
import subprocess
from urllib.request import Request, urlopen


def approved_run(sha, runs):
    matching = [run for run in runs if run.get("head_sha") == sha
                and run.get("event") in {"push", "workflow_dispatch"}
                and run.get("head_branch") == "main"
                and run.get("path") == ".github/workflows/checker-ci.yml"]
    if not matching:
        raise ValueError("No Checker CI push/manual run exists for this exact commit")
    # A rerun retains its original ID. Compare attempt activity across runs,
    # and fail closed while any relevant attempt is still pending.
    if any(run.get("status") != "completed" for run in matching):
        raise ValueError("A Checker qualification run is still pending")

    def activity(run):
        timestamps = [datetime.fromisoformat(run[field].replace("Z", "+00:00"))
                      for field in ("run_started_at", "updated_at")]
        if any(stamp.tzinfo is None for stamp in timestamps):
            raise ValueError("Checker run activity timestamps must include a timezone")
        return max(timestamps), run["id"], run.get("run_attempt", 1)

    newest = max(matching, key=activity)
    if newest.get("status") != "completed" or newest.get("conclusion") != "success":
        raise ValueError(f"Latest Checker CI run has not passed: {newest.get('html_url')}")
    return newest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("ref", nargs="?", default="HEAD")
    args = parser.parse_args()
    sha = subprocess.check_output(["git", "rev-parse", f"{args.ref}^{{commit}}"], text=True).strip()
    workflow = subprocess.check_output([
        "git", "show", f"{sha}:.github/workflows/checker-ci.yml",
    ], text=True)
    if "python tools/qualify_release.py" not in workflow:
        raise ValueError("This commit predates the full lifecycle qualification gate")
    headers = {"Accept": "application/vnd.github+json", "User-Agent": "Checker-release-gate"}
    if os.environ.get("GITHUB_TOKEN"):
        headers["Authorization"] = "Bearer " + os.environ["GITHUB_TOKEN"]
    req = Request(
        "https://api.github.com/repos/HUKA-Taro/channeli-checker/actions/"
        f"runs?head_sha={sha}&branch=main&per_page=100", headers=headers,
    )
    with urlopen(req, timeout=30) as response:
        runs = json.load(response)["workflow_runs"]
    run = approved_run(sha, runs)
    print(f"Checker CI passed for {sha}: {run['html_url']}")
    print("Publish only this commit after reviewing the qualification logs.")


if __name__ == "__main__":
    main()

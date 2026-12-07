"""Resolve and fetch the published baseline before isolated lifecycle tests."""
import argparse
import json
import os
import re
import subprocess
from urllib.request import Request, urlopen


def resolve_baseline(ref):
    if ref != "latest" and not re.fullmatch(r"v\d+\.\d+\.\d+", ref):
        raise ValueError("Baseline must be a stable vMAJOR.MINOR.PATCH tag")
    endpoint = "latest" if ref == "latest" else "tags/" + ref
    headers = {"User-Agent": "Checker-release-qualification"}
    token = os.environ.get("GITHUB_TOKEN") or os.environ.get("GH_TOKEN")
    if token:
        headers["Authorization"] = "Bearer " + token
    req = Request(
        "https://api.github.com/repos/HUKA-Taro/channeli-checker/releases/" + endpoint,
        headers=headers,
    )
    with urlopen(req, timeout=30) as response:
        release = json.load(response)
    if release.get("draft") or release.get("prerelease") or not release.get("published_at"):
        raise ValueError("Baseline must be a published stable release")
    tag = release["tag_name"]
    if not re.fullmatch(r"v\d+\.\d+\.\d+", tag) or (ref != "latest" and tag != ref):
        raise ValueError("Baseline release tag does not match the requested stable tag")
    ref = tag
    subprocess.run([
        "git", "fetch", "--no-tags", "https://github.com/HUKA-Taro/channeli-checker.git",
        f"refs/tags/{ref}:refs/tags/{ref}",
    ], check=True, timeout=120)
    sha = subprocess.check_output(["git", "rev-parse", f"{ref}^{{commit}}"], text=True).strip()
    print(f"Published baseline: {ref} ({sha})")
    return ref


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("ref", nargs="?", default="latest")
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    ref = resolve_baseline(args.ref)
    with open(args.output, "a", encoding="utf-8") as stream:
        stream.write(f"CHECKER_BASELINE={ref}\n")

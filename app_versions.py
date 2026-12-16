"""Publish Android version policies from stable GitHub releases."""
import json
import logging
from runtime_control import audit_event, log_operation_error, metric
import re
from email.utils import parsedate_to_datetime
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import Request, urlopen
import time

from google.cloud.firestore import SERVER_TIMESTAMP

RELEASE_REPOS = {
    "noticeboardv2": "HUKA-Taro/noticeboard_v2",
    "placementv2": "HUKA-Taro/placement_v2",
}
TAG = re.compile(r"v(\d+\.\d+\.\d+)$")
INTERVAL_SECONDS = 300
MAX_RATE_LIMIT_DELAY_SECONDS = 3600
RPC_OPTIONS = {"timeout": 5, "retry": None}


def github_retry_delay(error):
    """Return a bounded server-directed cooldown for GitHub API throttling."""
    if error.code not in {403, 429}:
        return 0
    headers = error.headers or {}
    delay = 0
    retry_after = headers.get("Retry-After")
    if retry_after:
        try:
            delay = int(retry_after)
        except ValueError:
            try:
                delay = int(parsedate_to_datetime(retry_after).timestamp() - time.time())
            except (TypeError, ValueError, OverflowError):
                delay = 0
    if delay <= 0 and headers.get("X-RateLimit-Remaining") == "0":
        try:
            delay = int(headers.get("X-RateLimit-Reset", "0")) - int(time.time())
        except (TypeError, ValueError):
            delay = 0
    if delay <= 0 and (error.code == 429 or "rate limit" in str(error.reason).casefold()):
        delay = INTERVAL_SECONDS
    return min(MAX_RATE_LIMIT_DELAY_SECONDS, max(0, delay))


def tagged_build_number(app, repo, tag, version):
    paths = ("pubspec.yaml", "noticeboard/pubspec.yaml") if app == "noticeboardv2" else ("pubspec.yaml",)
    for path in paths:
        url = f"https://raw.githubusercontent.com/{repo}/{tag}/{path}"
        try:
            request = Request(url, headers={"User-Agent": "ChanneliChecker"})
            with urlopen(request, timeout=10) as response:
                pubspec = response.read().decode("utf-8")
        except HTTPError as error:
            if error.code == 404:
                continue
            raise
        match = re.search(r"^version:[ \t]*(\d+\.\d+\.\d+)\+([1-9]\d*)[ \t]*(?:#[^\r\n]*)?\r?$",
                          pubspec, re.MULTILINE)
        if match and match[1] == version:
            return int(match[2])
        return None
    return None


def release_policy(app, repo):
    request = Request(
        f"https://api.github.com/repos/{repo}/releases/latest",
        headers={"Accept": "application/vnd.github+json", "User-Agent": "ChanneliChecker"},
    )
    with urlopen(request, timeout=10) as response:
        release = json.load(response)
    tag = release.get("tag_name", "")
    match = TAG.fullmatch(tag)
    if not match or release.get("draft") or release.get("prerelease"):
        return None
    version = match[1]
    downloads = []
    for asset in release.get("assets", ()):
        name = asset.get("name", "")
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._+-]*\.apk", name):
            continue
        url = f"https://github.com/{repo}/releases/download/{tag}/{quote(name)}"
        if (asset.get("state") == "uploaded"
                and asset.get("size", 0) > 0
                and re.fullmatch(r"sha256:[a-f0-9]{64}", asset.get("digest") or "")
                and asset.get("browser_download_url") == url):
            downloads.append(url)
    if len(downloads) != 1:
        return None
    build = tagged_build_number(app, repo, tag, version)
    if build is None:
        return None
    return {"minimum_build": build, "version": version, "download_url": downloads[0]}



def publish_versions(client):
    for app, repo in RELEASE_REPOS.items():
        try:
            metric("app_versions", "checks")
            policy = release_policy(app, repo)
            if policy is None:
                metric("app_versions", "invalid_releases")
                logging.warning("No valid stable APK release policy for %s", app)
                audit_event("app_version_check", app=app, result="invalid_release_policy")
                continue
            ref = client.document(f"app_versions/{app}")
            previous = ref.get(**RPC_OPTIONS)
            old = previous.to_dict() or {}
            if policy["minimum_build"] <= old.get("minimum_build", 0):
                audit_event(
                    "app_version_check", app=app, result="unchanged",
                    version=policy["version"], minimum_build=policy["minimum_build"],
                )
                continue
            fields = {**policy, "updated_at": SERVER_TIMESTAMP}
            if previous.exists:
                ref.update(fields,
                           option=client.write_option(last_update_time=previous.update_time),
                           **RPC_OPTIONS)
            else:
                ref.create(fields, **RPC_OPTIONS)
            metric("app_versions", "policies_published")
            logging.info("Published %s version policy %s", app, policy["version"])
            audit_event(
                "app_version_check", app=app, result="policy_published",
                version=policy["version"], minimum_build=policy["minimum_build"],
            )
        except HTTPError as error:
            metric("app_versions", "failures")
            delay = github_retry_delay(error)
            log_operation_error("publish app version policy", error, app=app,
                                http_status=error.code,
                                retry_after_seconds=delay)
            if delay:
                metric("app_versions", "rate_limited")
            audit_event(
                "app_version_check", app=app, result="failed",
                error_type="HTTPError", http_status=error.code,
                retry_after_seconds=delay,
            )
            if delay:
                return delay
        except Exception as error:
            metric("app_versions", "failures")
            log_operation_error("publish app version policy", error, app=app)
            audit_event("app_version_check", app=app, result="failed",
                        error_type=type(error).__name__)
    return 0

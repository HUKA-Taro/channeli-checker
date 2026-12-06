"""Validation matrix for the Android release policies published to Firestore."""

from email.message import Message
import io
import json
import unittest
from urllib.error import HTTPError
from unittest.mock import patch

import app_versions


class AppVersionPolicyTests(unittest.TestCase):
    def release(self, app, version, *, draft=False, prerelease=False, assets=None):
        repo = app_versions.RELEASE_REPOS[app]
        asset_name = f"{app}-{version}.apk"
        asset = {
            "name": asset_name,
            "state": "uploaded",
            "size": 1234,
            "digest": "sha256:" + "a" * 64,
            "browser_download_url": f"https://github.com/{repo}/releases/download/v{version}/{asset_name}",
        }
        return repo, {
            "tag_name": f"v{version}",
            "draft": draft,
            "prerelease": prerelease,
            "assets": [asset] if assets is None else assets,
        }, asset

    @staticmethod
    def release_response(data):
        return io.BytesIO(json.dumps(data).encode("utf-8"))

    def test_accepts_only_valid_latest_release_for_both_apps(self):
        for app, version, build in (
            ("noticeboardv2", "2.1.5", 16),
            ("placementv2", "2.3.3", 17),
        ):
            repo, release, _ = self.release(app, version)
            pubspec = io.BytesIO(f"version: {version}+{build}\n".encode("utf-8"))
            with self.subTest(app=app), patch.object(
                app_versions, "urlopen",
                side_effect=[self.release_response(release), pubspec],
            ) as open_url:
                policy = app_versions.release_policy(app, repo)
            self.assertEqual(policy["version"], version)
            self.assertEqual(policy["minimum_build"], build)
            self.assertTrue(policy["download_url"].endswith(".apk"))
            self.assertEqual(open_url.call_count, 2)

    def test_draft_prerelease_and_non_semver_tags_are_rejected(self):
        repo, base, _ = self.release("placementv2", "2.3.4")
        cases = []
        for field in ("draft", "prerelease"):
            release = dict(base)
            release[field] = True
            cases.append(release)
        bad_tag = dict(base)
        bad_tag["tag_name"] = "v2.3.4-rc.1"
        cases.append(bad_tag)

        for release in cases:
            with self.subTest(release=release), patch.object(
                app_versions, "urlopen", return_value=self.release_response(release),
            ) as open_url:
                self.assertIsNone(app_versions.release_policy("placementv2", repo))
                open_url.assert_called_once()

    def test_bad_apk_asset_metadata_and_ambiguous_assets_are_rejected(self):
        repo, base, asset = self.release("placementv2", "2.3.4")
        invalid_assets = []
        for field, value in (
            ("state", "new"),
            ("size", 0),
            ("digest", "sha256:bad"),
            ("browser_download_url", "https://example.com/untrusted.apk"),
            ("name", "../placement.apk"),
        ):
            invalid = dict(asset)
            invalid[field] = value
            invalid_assets.append([invalid])
        invalid_assets.extend(([], [asset, dict(asset)]))

        for assets in invalid_assets:
            release = {**base, "assets": assets}
            with self.subTest(assets=assets), patch.object(
                app_versions, "urlopen", return_value=self.release_response(release),
            ) as open_url:
                self.assertIsNone(app_versions.release_policy("placementv2", repo))
                open_url.assert_called_once()

    def test_pubspec_version_must_match_release_tag_and_have_positive_build(self):
        repo, release, _ = self.release("placementv2", "2.3.4")
        for pubspec in (
            "version: 2.3.3+17\n",
            "version: 2.3.4+0\n",
            "version: malformed\n",
        ):
            with self.subTest(pubspec=pubspec), patch.object(
                app_versions, "urlopen",
                side_effect=[self.release_response(release), io.BytesIO(pubspec.encode())],
            ):
                self.assertIsNone(app_versions.release_policy("placementv2", repo))

    def test_noticeboard_uses_nested_pubspec_when_root_file_is_absent(self):
        app = "noticeboardv2"
        version, build = "2.1.6", 17
        repo, release, _ = self.release(app, version)
        missing = HTTPError("https://raw.githubusercontent.com/missing", 404, "Not Found", Message(), None)
        with patch.object(
            app_versions,
            "urlopen",
            side_effect=[
                self.release_response(release),
                missing,
                io.BytesIO(f"version: {version}+{build}\n".encode()),
            ],
        ) as open_url:
            policy = app_versions.release_policy(app, repo)
        self.assertEqual(policy["minimum_build"], build)
        self.assertEqual(open_url.call_count, 3)


if __name__ == "__main__":
    unittest.main()

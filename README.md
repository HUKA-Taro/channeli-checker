# Channel i Checker

Channel i Checker is a self-hosted service for the Noticeboard V2 and Placement V2 Android apps. It reads the public notice and results feeds from a machine that can reach IIT Roorkee's Channel i network, detects new or changed entries, and sends Firebase Cloud Messaging (FCM) notifications.

## What it checks

| Feed | Sends an alert when | App/topic |
| --- | --- | --- |
| Noticeboard | A notice is added or its content changes | Noticeboard V2 |
| Placement results | A company-wise placement result is added or changes | Placement V2 — Placement alerts |
| Internship results | A company-wise internship result is added or changes | Placement V2 — Internship alerts |

On first successful contact with a feed, the checker saves a baseline without alerting on existing records. It compares later responses with that saved snapshot. It does not monitor application deadlines. Polling continues even when an app has no subscribers unless an administrator disables that feed.

## Two ways to run the checker

### Windows tray app

Use the tray app when you want to start and stop polling yourself on a Windows laptop. It has a small status window and a notification-area menu.

- Start or stop feed checking.
- See record counts and the time of the last cycle.
- Send a test push to Noticeboard V2, Placement V2, or both apps.
- Store local settings, snapshot, and logs under `.local-checker`.
- Publish the checker heartbeat and app release policies to Firestore when configured.

Double-click **Start Checker.cmd**. On first run it creates `.venv` and installs dependencies. Choose **Configure Firebase key** to select the Firebase Admin service-account JSON, then use **Start checking**. Closing the window hides it in the system tray; use **Stop checking** to stop polls or **Quit** in the tray menu to exit. Startup with Windows is optional.

To check the feeds once, without starting continuous polling or sending alerts:

```powershell
Start Checker.cmd --check
```

The Windows tray app does not update its own code. It can publish app version policies, but the Linux Home Lab launcher handles checker updates.

### Linux Home Lab service

Use the Home Lab mode for a continuously running checker. The service command must run **`run_homelab.py`**. It is the bootstrap that supervises the other processes. **`run_local.py` is only the feed worker and is not the Home Lab service command.**

The host or container manager must keep the command running and restart the container after a host reboot. Run it as a dedicated, unprivileged Linux user.

```sh
git clone https://github.com/HUKA-Taro/channeli-checker.git
cd channeli-checker
chmod 600 /path/to/firebase-fcm.json
python3 run_homelab.py /path/to/firebase-fcm.json
```

Keep the Firebase key outside the checkout. Do not commit it or copy it into the GitHub release. The checker does not require a Channel i session cookie or an inbound public HTTPS endpoint.

**First start on v1.1:** stop the old v1.0.x process, update the checkout to the v1.1 release, and start `run_homelab.py` using the existing Firebase key and service command. This one-time manual replacement activates the new bootstrap. The old v1.0.10 launcher cannot replace itself with the new supervisor architecture. Once v1.1 is running, compatible checker releases are staged and restarted by the new bootstrap without a manual restart.

## Network and poll behavior

- The Home Lab must use IITR Wi-Fi or another IITR-approved route that can access the Channel i feeds. A timeout or `403 Forbidden` means that feed was not readable from the host at that time.
- The normal poll interval is five seconds. Feeds are requested one after another, so slow responses can extend a cycle.
- Each request has a ten-second timeout. Failed feeds retry with increasing delays capped at 30 seconds; other feeds continue independently.
- A failed request preserves the last good snapshot. When access returns, the checker compares the feed with that snapshot.
- Five seconds is a poll target, not a guarantee of push delivery time. Feed response time, network access, retry delays, FCM, Android notification permission, and app notification preferences all affect delivery.

The three feeds are independently configurable. The default is all enabled. A remote administrator can pause individual feeds or change the poll interval from 1 to 3600 seconds; settings persist on the Home Lab across restarts and releases.

## Firestore and Firebase

The checker uses the same Firebase project as the apps for FCM. The Linux Home Lab can also use the existing Firestore database named `checker-status` to publish a public heartbeat, update app minimum-version policies, and read private administrative mailbox commands. Those status functions are separate from feed polling: temporary Firestore trouble does not stop the feed worker.

The existing setup needs:

1. The `checker-status` Firestore database.
2. The rules in `firestore.status.rules`, selected by `firebase.status.config`.
3. The Home Lab service account with Firestore access and Firebase Cloud Messaging permission.
4. A private laptop status credential with permission to read and write the command documents, if you want to use `checker_status.py` remotely.

The checker uses the Firebase Admin SDK for these operations. Admin SDK calls use Google Cloud IAM and bypass Firestore Security Rules. The installed mobile apps use the Firestore rules for their own allowed reads and writes. For the existing `checker-status` database and service-account configuration, this checker update adds no new Firebase collections, database, or rules deployment. If the service account, database, or app rules have changed, verify them separately in Firebase Console or Google Cloud Console.

When Firestore status is enabled, the Home Lab:

- Publishes feed health about every 30 seconds. The apps show this status in **Profile > Notification settings** and refresh it while that page is open.
- Checks the private command mailbox about every 15 seconds.
- Checks public app releases about every five minutes and advances an app's Firestore minimum-build policy only when it finds a valid newer release.

## Remote Home Lab controls

Run these commands from the checker folder using the private laptop status credential. The `checker_status.py` command sends a Firestore mailbox request; it does not open a public port.

```powershell
.venv\Scripts\python.exe checker_status.py --key "E:/path/to/laptop-status.json" --version
.venv\Scripts\python.exe checker_status.py --key "E:/path/to/laptop-status.json" --stats
.venv\Scripts\python.exe checker_status.py --key "E:/path/to/laptop-status.json" --update
```

Available controls include:

- `--version` — ask for the running runtime and bootstrap versions and update state.
- `--update` — ask the Home Lab to check GitHub for a checker release immediately.
- `--interval N` — set the persistent poll interval in seconds (1–3600).
- `--feed notices=off` (or `placement_company` / `internship_company`) — pause a feed. Use `on` to resume it.
- `--defaults` — restore five-second polling and enable every feed.
- `--restart-worker` — restart the feed worker without restarting the Home Lab bootstrap.
- `--stats` — retrieve feed, push, and update statistics.
- `--logs recent` or `--logs all` — request a recent or seven-day log export as a ZIP.

A command is checked by the Home Lab about every 15 seconds. `--update` first queues a check; it is not confirmation that an update finished. Run `--version` or `--stats` again to read progress and any rollback reason. A missing reply usually means the service is stopped, Firestore/IAM is unavailable, or the credential cannot access the mailbox.

Logs rotate daily and retain about seven days. They record request outcomes and timing, not response bodies, Firebase keys, or authorization headers. Remote log exports are transferred through private Firestore documents and cleaned up after download or expiry.

## How managed updates work

The Home Lab has three cooperating processes:

1. **Bootstrap — `run_homelab.py`:** owns the single-instance lock and starts or restarts the active runtime.
2. **Runtime supervisor — `runtime_supervisor.py`:** supervises the feed worker, checks the official stable GitHub releases hourly (or on a remote request), stages a candidate in an isolated Git worktree, and prepares the matching Python environment.
3. **Temporary bootstrap updater — `bootstrap_updater.py`:** runs only when a release changes the bootstrap. It starts the candidate bootstrap and waits for a completed poll cycle and a healthy handoff window. If that fails, it rolls back to the previous bootstrap/runtime.

A runtime-only update is started by the current bootstrap. An update that changes the bootstrap uses the temporary handoff process, which exits after the candidate takes over. Previous runtime files and the persistent `.local-checker` state remain available for rollback and snapshot continuity. This design avoids routine manual restarts after the one-time v1.1 startup. It does not recover a bootstrap process that has crashed unless the host/container manager restarts the service, and it cannot start the service after a host reboot unless that manager is configured to do so.

The updater accepts only forward releases whose tagged commit is on the official `main` branch. Releases must use a stable `vMAJOR.MINOR.PATCH` tag and include the required runtime files. Future checker releases must preserve this contract.

## Publishing app updates

The Home Lab can update `app_versions/noticeboardv2` and `app_versions/placementv2` based on public app releases. A release is accepted only when:

1. It is stable, not a draft or prerelease, and its tag is `vMAJOR.MINOR.PATCH`.
2. Its tagged `pubspec.yaml` version matches the tag and includes a positive Android build number.
3. Exactly one valid, fully uploaded APK asset is attached, with a GitHub SHA-256 digest.
4. The app repo and APK are publicly readable so the Android app can download the APK.

The checker reads the release tag and build number from GitHub. It advances the Firestore policy only if that build is newer than the stored minimum. Keep the version, tag, and APK filename consistent, for example `noticeboardv2-2.4.0.apk` or `placementv2-2.4.0.apk`.

## Common problems

| Symptom | What to check |
| --- | --- |
| Feed timeout or 403 | Confirm the Home Lab is on IITR Wi-Fi or an approved route. The last successful snapshot is retained while access is unavailable. |
| App says checker online, feed not ready | The heartbeat is recent, but that feed has not had a successful poll. Check the Home Lab logs and its network route. |
| Test push accepted but phone shows nothing | Confirm the app uses the same Firebase project, Android notifications are allowed, and the app's matching alert preference is on. FCM acceptance does not prove Android displayed it. |
| No `--version` response | Check that `run_homelab.py` is running, Firestore is reachable, and the laptop status credential has mailbox access. |
| App does not see its latest release | Check the release tag, `pubspec.yaml` version/build, APK asset count and digest, public download access, and the `app_versions` document. The checker refreshes policies every five minutes. |
| Update was queued but did not finish | Query `--version` or `--stats` for progress. Check GitHub connectivity, dependency installation, the staged candidate's startup, and the rollback reason in logs. |

## Repository map

| File | Purpose |
| --- | --- |
| `run_homelab.py` | Persistent Linux bootstrap and process owner. |
| `runtime_supervisor.py` | Release staging, update checks, and feed-worker supervision. |
| `bootstrap_updater.py` | Transactional handoff when bootstrap code changes. |
| `run_local.py` and `poller.py` | Polling worker and feed-change detection. |
| `runtime_control.py` and `remote_commands.py` | Local settings, statistics, logs, and remote command processing. |
| `checker_status.py` and `app_versions.py` | Firestore heartbeat/mailbox CLI and app release policies. |
| `checker_tray.py`, `Start Checker.cmd` | Windows tray app and launcher. |
| `firestore.status.rules`, `firebase.status.config` | Firestore rules and database selection. |
| `tests/` | Local unit tests for polling, settings, updates, and rollback. |

## Local development

Install Python 3.11 or newer. On Linux, also install Git and Python `venv` support. On Windows, `Start Checker.cmd` creates the virtual environment. For development or to run the existing tests:

```sh
python -m venv .venv
# Activate .venv, then:
pip install -r requirements.txt
python -m unittest discover -s tests -v
```

Never commit `.local-checker`, `.venv`, Firebase service-account JSON, or exported logs. These paths are ignored by Git. Keep the Home Lab Firebase key outside the repository and restrict it to the service account.
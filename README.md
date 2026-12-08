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
- See record counts and the time of the last cycle for Noticeboard, placement-company results, and internship-company results.
- Set a local default polling interval and optional per-feed intervals (1–1800 seconds), and enable or pause each feed. A blank feed interval follows the default. These settings are saved under `.local-checker` and affect this Windows computer only.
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

The host or container manager must restart the service when `run_homelab.py` exits and restart the container after a host reboot. After a bootstrap-changing update passes its health window, the updater keeps one backup at `.local-checker/bootstrap-backup.py`, atomically replaces `run_homelab.py` in the source checkout, and exits so the service can restart from that installed launcher. The next successful bootstrap update replaces that single backup. Preserve `.local-checker` across container restarts and give the dedicated, unprivileged service user write access to the checkout and runtime directory.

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
- The default interval is five seconds. Each feed can override it; enabled feeds are requested one after another when due, so slow responses can extend a cycle.
- Each request has a ten-second timeout. Failed feeds retry with increasing delays capped at 30 seconds; other feeds continue independently.
- A failed request preserves the last good snapshot. When access returns, the checker compares the feed with that snapshot.
- Each new checker process quietly refreshes a baseline for enabled feeds before sending change alerts. Changes accumulated while it was stopped are absorbed into that baseline. If the first request fails, the old snapshot is kept and the quiet baseline is retried after backoff.
- Five seconds is a poll target, not a guarantee of push delivery time. Feed response time, network access, retry delays, FCM, Android notification permission, and app notification preferences all affect delivery.

The three feeds are independently configurable. All are enabled by default, and each uses the shared default interval of five seconds unless it has its own override. You can set Noticeboard, Placement, and Internship to different intervals from 1 to 1800 seconds to reduce requests to Channel i. Overrides persist on the Home Lab; changing the default affects feeds without an override. Remote settings and the Admin Tools GUI support per-feed overrides. A blank per-feed value means “use the default.” The poller wakes at the shortest enabled interval and requests each feed only when its own interval is due.

## Firestore and Firebase

The checker uses the same Firebase project as the apps for FCM. The Linux Home Lab can also use the existing Firestore database named `checker-status` to publish a public heartbeat, update app minimum-version policies, and read private administrative mailbox commands. Checker health and remote-control records are grouped under the `checker_status` collection; the apps continue to read the existing `checker_status/public` document. Those status functions are separate from feed polling: temporary Firestore trouble does not stop the feed worker.

The four top-level Firestore collections are `app_versions`, `noticeboard_devices`, `placement_devices`, and `checker_status`. Within `checker_status`, `hosts` and `public` are stable documents, while `homelab_control` groups the named command mailboxes and their temporary log chunks.

The existing setup needs:

1. The `checker-status` Firestore database.
2. The rules in `firestore.status.rules`, selected by `firebase.status.config`; the app-facing `checker_status/public` path remains unchanged.
3. The Home Lab service account with Firestore access and Firebase Cloud Messaging permission.
4. A private laptop status credential with permission to read and write remote command documents, if you want to use `checker_status.py` remotely. Named mailboxes are nested under `checker_status/homelab_control/mailboxes/`; the parent document shows a small overview from active runtime records. Log chunks are under `checker_status/homelab_control/mailboxes/logs/chunks/0000`, `0001`, and so on.

The `homelab_control` overview contains `runtime_version`, `bootstrap_version`,
`last_started_at` (the current worker's start time), `last_update` (state, target
version, check time and error details), and `overview_updated_at`. It uses the
managed runtime's saved metadata rather than the original checkout's Git version.
It refreshes after worker startup or a change in runtime/update metadata; unchanged
polls do not write it again. Timestamps remain native Firestore instants, displayed
in IST when the Console viewer uses UTC+05:30. This is a historical summary, not a
heartbeat: use `checker_status/public` for current availability.

The checker uses the Firebase Admin SDK for these operations. Admin SDK calls use Google Cloud IAM and bypass Firestore Security Rules. The installed mobile apps use Firestore rules for their allowed reads and writes. The Home Lab control structure is grouped under `checker_status`: `hosts` tracks active checkers, `public` remains the app-readable health document, and `homelab_control` contains the named mailboxes. No app rebuild or Firestore Rules deployment is needed. The Home Lab and laptop identities need Firestore `get`, `create`, and `update` access for mailbox documents and numbered log chunks. The mailbox polling uses direct document reads rather than a collection query; downloaded or expired log payloads are cleared in place rather than deleted, so this design does not require Firestore list or delete permissions. Existing top-level `checker_commands` records from an older checker are not used by the named-mailbox version and can be removed after confirming no old request is still needed.

When Firestore status is enabled, the Home Lab:

- Publishes feed health about every 30 seconds. The apps show this status in **Profile > Notification settings** and refresh it while that page is open.
- Checks the private command mailbox about every 15 seconds.
- Checks public app releases about every five minutes and advances an app's Firestore minimum-build policy only when it finds a valid newer release.

## Remote Home Lab controls

These controls let your laptop send commands to a running **managed Home Lab** without opening a port or logging into the host. They use the private Firestore mailbox in the `checker-status` database.

### How a remote command travels

1. `checker_status.py` uses your private laptop service-account key to write a request to Firestore.
2. The Home Lab checks its named mailboxes about every 15 seconds. Only the managed Home Lab processes control requests; a Windows tray checker or `run_local.py` does not take them.
3. The Home Lab runs the requested action and writes the reply into that mailbox document.
4. Your laptop waits for the matching `request_id`, prints the reply, and leaves the latest request/reply visible in the named mailbox. The ID is a field used for every request, not a random document name. Per-feed intervals are also stored in the local `feed-intervals.json` sidecar so an older runtime rewriting `settings.json` cannot erase them. The shared settings mirror uses the slowest configured interval so older bootstraps do not assume a faster feed schedule. Log downloads use numbered temporary Firestore chunks; downloads clear their chunks. Expired exports are eligible for cleanup after one day. The supervisor checks for them hourly while active, never while master-paused; a force-resume also runs a catch-up sweep.

Status/settings/stats/log requests wait for the active mailbox cadence plus 30 seconds (up to 3,630 seconds at the maximum 60-minute cadence). Power, module and cadence changes return after being queued; use `power status` or the cadence/module listing to see whether they have been applied. Older Home Lab runtimes ignore unknown per-feed interval fields; the client reports an error if the reply does not confirm the requested override. If a request gets no reply, the Home Lab may be stopped, still running an older version without that command, or unable to access Firestore; it does not mean the request succeeded.

### Before using the commands

Run them from the checker repository on your laptop. Keep the laptop service-account JSON outside the repository and never share or commit it. Replace the example key path with the path to your authorized laptop key:

```powershell
$key = "E:\path\to\laptop-status.json"
$python = ".\.venv\Scripts\python.exe"
```

The key needs Firestore IAM access to the named mailbox documents and log chunks in `checker-status`. The Home Lab uses its own service-account identity. These are separate credentials; neither command requires your Channel i login or session cookie.

### Ask what version is running

```powershell
& $python .\checker_status.py --key $key --version
```

The reply shows the runtime release and commit, bootstrap release and commit, recent feed health, and any update state. This is the command to verify whether Home Lab is still on v1.0.10 or has started v1.1.0. If it says there was no reply, check that the managed `run_homelab.py` service is running and that Firestore is reachable.

### Ask it to check for a checker update

```powershell
& $python .\checker_status.py --key $key --update
```

This queues an immediate GitHub release check. It does not force-install a release or prove that an update finished. Query `--version` again afterward to see the update state, current versions, or a failure/rollback reason. The scheduled Checker update check defaults to once per hour and can be changed with `cadence checker-updates`.

### Change polling settings

Settings are saved by the Home Lab and survive its restart and checker updates. Each feed uses the shared default unless it has its own interval. The `interval` command shows the effective interval and enabled state for every feed.

```powershell
# Read the default and each feed's effective interval
& $python .\checker_status.py --key $key interval

# Set the shared default (1 to 1800 seconds)
& $python .\checker_status.py --key $key interval 5

# Set an individual feed, or make it inherit the shared default again
& $python .\checker_status.py --key $key interval notices 300
& $python .\checker_status.py --key $key interval placement 60
& $python .\checker_status.py --key $key interval internship 300
& $python .\checker_status.py --key $key interval placement default

# Pause or resume individual feeds
& $python .\checker_status.py --key $key --feed notices=off
& $python .\checker_status.py --key $key --feed notices=on
& $python .\checker_status.py --key $key --feed placement_company=off
& $python .\checker_status.py --key $key --feed internship_company=off

# Set the default interval and feed switches together
& $python .\checker_status.py --key $key interval 5 --feed notices=on --feed placement_company=on --feed internship_company=on

# Restore the five-second interval and enable every feed
& $python .\checker_status.py --key $key --defaults
```

Use the positional `interval` subcommand for new commands; the former `--interval N` spelling remains accepted as a compatibility alias for existing scripts. Shared intervals and feed switches use the existing settings mailbox. Per-feed intervals are confirmed from the Home Lab reply; a v1.1.11 worker does not support them, so the client reports when an override was not applied. The sidecar preserves existing overrides through that older runtime; use the v1.2 CLI to change or clear them. Feed names for switches are `notices`, `placement_company`, and `internship_company`; interval commands accept the shorter names `notices`, `placement`, and `internship`. Turning a feed off is a manual override; it remains off until turned on or `--defaults` is used. By default, feeds continue to be checked even when nobody is subscribed.

### Pause the Home Lab and tune runtime schedules

The `power` mailbox is handled by the supervisor, so the supervisor can keep running while the worker is paused. A paused Home Lab stops feed polling, heartbeat publishing, app-version checks and Checker self-updates. It checks only the power mailbox, by default once per minute. The control check can be set from 15 seconds to 60 minutes.

```powershell
# Show desired/applied power state, module switches, and schedules
& $python .\checker_status.py --key $key power status

# Pause until manually turned on, or pause for 7 days (604800 seconds)
& $python .\checker_status.py --key $key power off
& $python .\checker_status.py --key $key power off --for 604800
& $python .\checker_status.py --key $key power on

# List and change runtime schedules; all values are seconds
& $python .\checker_status.py --key $key cadence
& $python .\checker_status.py --key $key cadence power-mailbox 60
& $python .\checker_status.py --key $key cadence mailboxes 15
& $python .\checker_status.py --key $key cadence heartbeat 30
& $python .\checker_status.py --key $key cadence app-versions 300
& $python .\checker_status.py --key $key cadence checker-updates 3600

# Turn individual services off/on; timed module pauses auto-enable after the given seconds
& $python .\checker_status.py --key $key module
& $python .\checker_status.py --key $key module heartbeat off --for 432000
& $python .\checker_status.py --key $key module heartbeat on
& $python .\checker_status.py --key $key module checker-updates off
& $python .\checker_status.py --key $key module mailboxes off
```

Cadence defaults and limits: power mailbox 60 seconds (15–3600); active mailboxes 15 seconds (15–3600); heartbeat 30 seconds (15–3600); app-version checks 300 seconds (300–86400); Checker self-updates 3600 seconds (300–86400). The heartbeat expiry is extended with its configured cadence so a healthy host is not dropped between heartbeats. Timed power/module pauses accept 15–2,592,000 seconds (15 seconds to 30 days); omitting `--for` means stay off until manually turned on. A timed duration starts when the supervisor applies the command, and `power status` shows pending changes. The supervisor schedules a Firestore check for the timer deadline; if Firestore is unavailable, it retries using the normal short backoff. If a module timer expires while master power is still off, the saved module setting becomes on, but it stays inactive until master power resumes.

Master power affects the Home Lab-managed instance only; a separately running Windows tray is independent. While paused, normal status/settings/stats/log/worker mailboxes are inactive, but `power` and the power/mailbox cadence controls remain available. Log cleanup checks hourly while active for exports at least 24 hours old; a force-resume also runs a catch-up sweep. No cleanup runs while master-paused, and a failed sweep retries every minute while active without delaying worker startup. The worker refreshes feed baselines without sending a backlog of notifications. Bootstrap release validation requires a Firestore heartbeat while the heartbeat module is enabled; turning heartbeat off allows local worker/feed health validation but removes that heartbeat signal. The supervisor watchdog and update-readiness checks remain fixed safety loops.

### Inspect activity, restart the worker, or download logs

```powershell
# View feed and push statistics, current settings, runtime, and update progress
& $python .\checker_status.py --key $key --stats

# Restart only the polling worker (the bootstrap and supervisor stay up)
& $python .\checker_status.py --key $key --restart-worker

# Download timestamp-filtered last-12-hour logs, or the retained seven-day logs
& $python .\checker_status.py --key $key --logs recent
& $python .\checker_status.py --key $key --logs all --output .\checker-logs-7-days.zip
```

The Home Lab normally checks the mailbox about every 15 seconds. Use `--version` to inspect its version and feed health; use `--stats` for settings, counters, uptime, and update progress; use `--logs` when you need diagnostic detail. `recent` filters timestamped records across active and rotated files to the last 12 hours; `all` includes retained files from the last seven days. New activity, audit, supervisor, and bootstrap log timestamps and daily rotation dates use IST. ZIP entries use names such as `checker_YYYY-MM-DD.log` and `checker_audit_YYYY-MM-DD.log`, so VS Code recognizes them as logs. Firestore stores timestamps as timezone-independent instants; its Console displays them in the viewer's timezone (UTC+05:30 in the current setup). Keep these fields as native timestamps so expiry and age comparisons continue to work. Audit logs record remote command IDs and outcomes, polling setting changes, app-version policy checks (normally every five minutes, with longer waits when GitHub rate-limits requests), and hourly or requested Checker update checks. They record event details and changed values, not request payloads, Firebase keys, or authorization headers.

## How managed updates work

The installed bootstrap uses only Python's standard library, because promotion
updates the fixed `run_homelab.py` file while adjacent checkout modules may still
be older. Before promotion is committed, a separate process loads the installed
launcher and initializes its logging from that directory. If this probe fails,
the previous launcher is restored. This probe does not simulate Docker itself.

Bootstrap candidates receive a short 30-second health observation after readiness.
The same worker must advance its poll cycles and keep publishing fresh Firestore
heartbeats. Health loss or a worker restart resets the observation window. Slow
configured polling intervals extend the deadline to allow another real cycle.
Feed availability remains separate from process health; an upstream outage alone
does not prove the candidate code is broken.

After promotion, `restart-confirmation.json` persists the target version and
recovery information across Docker's restart. The installed bootstrap confirms
completion only after five continuous healthy minutes of installed runtime
readiness, further cycle progress, and fresh Firestore heartbeats. A worker
restart or loss of health resets this observation window. Its confirmation timeout starts at actual startup,
so time spent with the container stopped does not consume the recovery window.
If startup fails or confirmation times out, the launcher backup and previous
runtime are restored and the fixed launcher is re-executed inside the container.

The update mailbox keeps its initial command acknowledgement and exposes live
progress separately in `update_state` and `update_status`. States include
`validating_candidate`, `awaiting_restart_confirmation`, `complete`, `failed`,
and `rolled_back`. Failures include a stage, timestamp, readable reason, and
`error_code` such as `CANDIDATE_HEALTH_TIMEOUT`, `CANDIDATE_EXITED`, or
`INSTALLED_STARTUP_FAILED`. Status sync retries while a worker is running.
If the entire container stays stopped, it cannot publish another result; its
last progress record remains visible until recovery.

Docker must restart the fixed service command after a successful exit (code 0),
as well as after a failure. Check the actual container entrypoint and restart
policy before recovering a stopped deployment. Preserve the Firebase key and
`.local-checker`; deleting them loses settings, snapshots, and rollback metadata.
For a deployment already failing to start with the old logging import error,
the fixed launcher must first be installed at the actual Docker entrypoint path;
publishing a release alone cannot repair a stopped updater.

Remote log exports reject more than 16 MiB of retained source logs or an 8 MiB
ZIP, with an explicit failed-command response. Larger archives require host-side
collection. This bounds memory use and avoids uploading a partial archive.

Update preparation currently runs synchronously: Git and dependency installation
can delay worker supervision until their bounded operations return. Release
worktrees and dependency environments are retained, so host disk space still
needs monitoring. Process readiness proves polling-loop progress; upstream feed
availability and push acceptance must be checked separately after recovery.

The Home Lab has three cooperating processes:

1. **Bootstrap — `run_homelab.py`:** owns the single-instance lock and starts or restarts the active runtime.
2. **Runtime supervisor — `runtime_supervisor.py`:** supervises the feed worker, checks the official stable GitHub releases hourly (or on a remote request), stages a candidate in an isolated Git worktree, and prepares the matching Python environment.
3. **Temporary bootstrap updater — `bootstrap_updater.py`:** runs only when a release changes the bootstrap. It starts the candidate bootstrap and waits for a completed poll cycle and a healthy handoff window. If healthy, it backs up and atomically installs the candidate `run_homelab.py`; if the install or metadata commit fails, it restores the previous launcher and rolls back the runtime.

A runtime-only update is started by the current bootstrap. An update that changes the bootstrap uses the temporary handoff process; after the candidate is healthy, it installs the candidate launcher and exits so the service manager restarts the same command with the new file. Previous runtime files, the launcher backup, and persistent `.local-checker` state remain available for rollback and snapshot continuity. The bootstrap retries recoverable runtime, lock, and state errors itself. A host/container manager is still required to recover from process termination by the operating system (for example, OOM kill or SIGKILL) and to start the service after a host reboot.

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
| `checker_status.py` and `app_versions.py` | Firestore heartbeat, named remote mailboxes, and app release policies. |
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

The GitHub Actions `Checker CI` workflow runs tests and source-import checks on
Linux with Python 3.11 and 3.14, then checks the Windows tray import and tests on
Windows with Python 3.11. It reports branch coverage and enforces a 60% combined
floor across the core runtime modules. A separate job tests heartbeat, named
mailboxes, and app-facing Firestore rules against a disposable emulator with a
test-only service account. No job connects to production Firebase, Channel i,
FCM, or a physical Home Lab; a released backend still needs a deployment health
check.

Never commit `.local-checker`, `.venv`, Firebase service-account JSON, or exported logs. These paths are ignored by Git. Keep the Home Lab Firebase key outside the repository and restrict it to the service account.

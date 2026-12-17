# Channel i Checker

Channel i Checker is a Python service that watches three Channel i feeds and sends push notifications when new or changed records appear. It supports a self-managed Windows tray mode and a continuously managed Linux/Home Lab mode.

This guide starts with the big picture, then explains how to run Checker, how its processes and data fit together, how to control a managed Home Lab, and how to work on the code.

## At a glance

| Feed | What it watches | Notification destination |
| --- | --- | --- |
| Notices | Noticeboard entries and their content | Noticeboard V2 |
| Placement | Company-wise placement results | Placement V2 placement alerts |
| Internship | Company-wise internship results | Placement V2 internship alerts |

Checker reads feed data from a machine that can reach the IIT Roorkee Channel i service. It remembers the last successful result, compares later results with it, and sends Firebase Cloud Messaging (FCM) notifications for feed changes. Placement and Internship company-index changes include additions, updates, and removals. Noticeboard alerts for new or updated notices. Checker does not monitor deadlines.

On startup, an instance quietly refreshes its baseline before sending change notifications. That prevents a backlog of changes collected while Checker was stopped from appearing as a burst of “new” notifications. Later successful polls are compared with the saved snapshot. A failed request retains the last good snapshot and retries with backoff.

Accepted feed notifications are also queued to the Firestore broadcast history so the apps can show recent notifications after they are opened. Checker retains up to 100 records per app for seven days, with active admin pins protected within the same limit. History writes retry separately from feed polling; a Firestore history problem does not delay an already accepted FCM notification.

## Choose how to run it

### Windows tray mode

Use this when you want to run and control Checker from a Windows computer. Start it with **Start Checker.cmd**. On first launch, the script creates `.venv` and installs the Python dependencies. In the window, configure the Firebase key and choose **Start checking**.

The tray can start and stop polling, show feed status and record counts, configure the shared and per-feed intervals, pause individual feeds, and send test notifications. Its settings and snapshots belong to that Windows machine. It is not the managed Home Lab service and cannot process the Home Lab’s remote command mailboxes.

To fetch each feed once without starting continuous polling or sending alerts:

```powershell
Start Checker.cmd --check
```

The Windows tray does not update its own Checker code. For a continuous backend that can update itself, use Home Lab mode.

### Linux / Home Lab mode

Use this for the continuously running backend. The service manager or container must start **`run_homelab.py`** :

```sh
git clone https://github.com/HUKA-Taro/channeli-checker.git
cd channeli-checker
python3 run_homelab.py /secure/path/firebase-admin.json
```

The Firebase service-account file must stay outside the repository and must not be committed or added to a release. Run Checker as a dedicated, unprivileged service user. The checkout and persistent runtime directory must be writable by that user. Keep `.local-checker` on persistent storage across container recreation; it contains settings, feed snapshots, update state, logs, and rollback data.

Configure Docker, systemd, or the hosting service to restart the configured `run_homelab.py` command after it exits, including a clean exit after a bootstrap update, and after the host or container restarts. Checker can retry many recoverable errors while running, but only the host/service manager can recover a process killed by the operating system or restart the service after a machine reboot. Verify the actual container entrypoint and restart policy for your deployment.

## How the pieces fit together

```mermaid
flowchart LR
    subgraph Workstations["Workstations and apps"]
        CLI["Admin laptop<br/>checker_status.py + remote_commands.py"]
        Tray["Optional Windows tray<br/>checker_tray.py"]
        Apps["Noticeboard and Placement apps"]
    end

    subgraph HomeLab["Managed Home Lab"]
        HostManager["Container or service manager"]
        Bootstrap["run_homelab.py<br/>fixed bootstrap"]
        Supervisor["runtime_supervisor.py<br/>starts worker; handles power and Checker updates"]
        Worker["run_local.py<br/>polling and managed service threads"]
        Poller["poller.py<br/>due feed checks, fetch, diff, push"]
        Control["runtime_control.py<br/>settings, mailbox processing, metrics"]
        AppVersions["app_versions.py<br/>release validation"]
        State[(".local-checker<br/>settings, snapshots, logs, recovery state")]
    end

    subgraph Firestore["Firestore control plane"]
        Mailboxes[("homelab_control/mailboxes<br/>commands and replies")]
        PublicStatus[("checker_status/public + hosts<br/>heartbeat and feed status")]
        Policies[("app_versions<br/>minimum supported builds")]
    end

    subgraph Services["External services"]
        Channeli["Channel i feed APIs"]
        GitHub["GitHub Releases"]
        FCM["Firebase Cloud Messaging"]
    end

    HostManager -->|starts and restarts the fixed command| Bootstrap
    Bootstrap -->|starts and monitors| Supervisor
    Supervisor -->|spawns and restarts| Worker
    Worker -->|runs| Poller
    Poller -->|requests each feed when due| Channeli
    Poller -->|new or updated feed alerts| FCM
    FCM --> Apps

    Poller -->|reads feed switches and intervals; records metrics| Control
    Poller -->|saves feed snapshots| State
    Worker -->|worker health and service settings| Control
    Supervisor <-->|power and service settings| Control
    Control <-->|local runtime files| State

    CLI -->|writes requests and reads replies| Mailboxes
    Mailboxes -->|power commands| Supervisor
    Mailboxes -->|module, settings, admin commands, and status queries| Worker
    Supervisor -->|power status replies| Mailboxes
    Worker -->|status, logs, and command replies| Mailboxes
    Worker -->|heartbeat and feed health| PublicStatus
    Worker -->|app release checks| AppVersions
    AppVersions -->|reads tags and APK metadata| GitHub
    AppVersions -->|publishes minimum builds| Policies
    Apps -->|reads backend expiry| PublicStatus
    Apps -->|reads minimum build policy| Policies

    Tray -.->|runs the same poller locally| Poller
    Tray -.->|reads and saves local settings| Control
    Tray -.->|opens the local feed snapshot| State
```

The Home Lab path runs through the bootstrap and supervisor; the optional Windows tray calls the same feed poller directly. Firestore carries commands and replies, plus the heartbeat and app-version data read by the apps.

### How a Checker release updates the Home Lab

```mermaid
flowchart LR
    Supervisor["runtime_supervisor.py"] -->|scheduled release check| GitHub["GitHub Releases"]
    GitHub -->|candidate source| Candidate["Candidate release"]
    Candidate --> Validate["Validate candidate and compare bootstrap digest"]
    Validate -->|bootstrap unchanged: runtime update| RuntimeSwitch["Select candidate runtime<br/>exit 75"]
    RuntimeSwitch --> Bootstrap["run_homelab.py<br/>starts selected runtime"]
    Validate -->|bootstrap changed: handoff required| Pending["Record pending bootstrap update<br/>exit 76"]
    Pending --> Bootstrap
    Bootstrap -->|launch candidate helper| Updater["bootstrap_updater.py"]
    Updater -->|backs up and atomically replaces launcher; returns success| Bootstrap
    Bootstrap -->|exits after successful handoff| Host["Container or service manager"]
    Host -->|restarts same configured command| Bootstrap
```

For a bootstrap change, the temporary updater exits after replacing the launcher. The container or service manager must then restart the same configured `run_homelab.py` command.

| File or folder | Role |
| --- | --- |
| `run_homelab.py` | Persistent Linux bootstrap and process owner. Keep it as the Home Lab entry point. |
| `runtime_supervisor.py` | Starts and watches the feed worker, handles managed scheduling and remote controls, and stages Checker updates. |
| `run_local.py` | Polling worker entry point used by both managed and local modes. |
| `poller.py` | Fetches the three feeds, compares records to saved snapshots, and sends notifications for changes. |
| `bootstrap_updater.py` | Temporary handoff process used when a release changes `run_homelab.py`. |
| `runtime_control.py` | Runtime settings, feed schedules, service controls, mailbox processing, and cleanup behavior. |
| `remote_commands.py` | Implements laptop-side remote command requests and displays replies. |
| `checker_status.py` | Laptop CLI for remote status, settings, logs, worker control, and update requests. |
| `checker_tray.py`, `Start Checker.cmd` | Windows tray interface and its launcher. |
| `app_versions.py` | Validates public app releases and updates app minimum-version policies in Firestore. |
| `firestore.status.rules`, `firebase.status.config` | Firestore rules and the Firebase CLI database configuration. |
| `tests/` | Unit, emulator-contract, and Linux lifecycle qualification tests. |
| `tools/` | Disposable emulator setup, release qualification, and release-gate helpers. |

## Polling and notifications

The private audit log links each `push_attempt` to `push_accepted` or
`push_failed` by `attempt_id`. It records the trigger, topic, feed, count,
title and body. Acceptance includes the FCM message ID and history queue
outcome. A queued history ID identifies the intended Firestore document.
Manual tray tests skip history. Acceptance does not confirm phone delivery.

For each changed notice, `notice_change_detected` links the same attempt to
the notice ID, abbreviated title, timestamps and reported uploader ID and
name when present. New means absent from the previous page-one snapshot.
An update means the returned record changed. The uploader may differ from
the editor. Keep log exports private because they include personal data.

The shared polling interval defaults to **5 seconds**. Each feed can use that default or have its own interval from **1 to 1,800 seconds** (30 minutes). Feeds are fetched independently when due, one at a time; a slow response can make a cycle take longer than its interval target. Each request has a timeout, and a failed feed backs off without discarding its last good snapshot or stopping the other feeds.

The interval is a polling target, not a push-delivery guarantee. Delivery also depends on Channel i reachability, request response time, retry delay, FCM acceptance, Android notification permission, and each app’s notification settings. An accepted FCM request does not guarantee that Android displayed a notification.

At startup, enabled feeds are quietly rebaselined before change alerts resume. If the initial fetch fails, the previous snapshot remains in place and Checker retries. Feeds are enabled by default, even if there are no app subscribers; disable a feed explicitly if it should stop being polled.

## Firebase and Firestore

Checker uses Firebase Cloud Messaging for notifications. In Home Lab mode, the same service identity can also publish Checker health, publish app update policies, and process private remote commands using the Firestore database named `checker-status`.

The important Firestore paths are:

| Path | Purpose |
| --- | --- |
| `checker_status/public` | App-readable combined Checker availability, feed status, last publish time (`updated_at`), and current aggregate expiry (`expires_at`). |
| `checker_status/hosts` | Individual running Checker host records and per-host expiry. |
| `checker_status/homelab_control` | Managed Home Lab overview and named control mailboxes. |
| `notification_history/{noticeboardv2\|placementv2}/items` | Broadcast history for feed notifications, readable by the apps and read-only to clients. Checker, Admin Tools, and Azure write records; history is capped at 100 records per app with seven-day expiry. |
| `app_versions/noticeboardv2` | Minimum Noticeboard app version/build policy. |
| `app_versions/placementv2` | Minimum Placement app version/build policy. |
| `noticeboard_devices`, `placement_devices` | App device records; these are owned by the apps and their rules. |

The Home Lab overview records high-level runtime and bootstrap versions, worker start time, and recent update information. It is not the live health signal; use `checker_status/public` and host records for current availability.

`checker_status/public.expires_at` is the latest expiry among currently valid Home Lab hosts. Each host expires after at least 90 seconds or three heartbeat intervals, whichever is longer. Apps can use this shared deadline instead of assuming a fixed heartbeat interval; `updated_at` remains the time the aggregate status was last published.

The Home Lab uses a Firebase Admin service-account identity. Admin SDK Firestore calls are authorized through Google Cloud IAM and bypass Firestore Security Rules. The Azure outage monitor also has a separate service account with database-scoped Firestore access for broadcast history. The mobile apps use Firestore rules. The `firestore.status.rules`, `firestore.status.indexes.json`, and `firebase.status.config` files describe the Checker status database configuration; review the intended database and permissions before deploying rule changes. Do not put credentials in this repository. Remote administration uses a separate private laptop credential with access to the named mailboxes; never share or commit that key either.

Status publishing and feed polling are separate functions. A temporary Firestore problem can make health or remote control unavailable while feed polling continues.

## Remote Home Lab controls

The laptop CLI writes a request to the named Firestore mailbox. The managed Home Lab checks mailboxes, performs the requested action, and writes a reply containing the matching request ID. This needs no inbound network port. Only a managed Home Lab processes these control requests; the Windows tray and an unmanaged local worker do not.

Set the path to the private laptop status key before using the examples below:

```powershell
$key = "E:\path\to\laptop-status.json"
$python = ".\.venv\Scripts\python.exe"
```

On Linux or macOS, use the Python executable from your active virtual environment. The examples run `checker_status.py` from the repository root.

### Complete command reference

The command-line tool is `checker_status.py`. Every command needs the private laptop Firebase key. `--database` is optional and defaults to `checker-status`:

```powershell
& $python .\checker_status.py --key $key [--database checker-status] --ACTION [VALUES]
```

The examples below use the PowerShell variables set above. On other shells, use the equivalent Python executable and quote paths as needed. Use `--help` to see the parser's current usage.

#### Read the running Home Lab

These are separate actions; run one at a time:

```powershell
# Ask which runtime and bootstrap versions are active, plus update state
& $python .\checker_status.py --key $key --version

# Read feed statistics, effective settings, and update progress
& $python .\checker_status.py --key $key --stats

# Ask the managed Home Lab to check GitHub for a new Checker release now
& $python .\checker_status.py --key $key --update

# Restart only the polling worker
& $python .\checker_status.py --key $key --restart-worker

# Download logs timestamped in the last 12 hours or retained for seven days
& $python .\checker_status.py --key $key --logs recent
& $python .\checker_status.py --key $key --logs all --output .\checker-logs.zip
```

`--logs` accepts only `recent` or `all`. `--output` selects the ZIP destination and is useful with a log request. The command's default output is `checker-logs.zip`. `--update` queues a release check; it neither forces an installation nor proves an update completed. Check `--version` or `--stats` afterward for progress and the result. A worker restart leaves the bootstrap and supervisor running.

These actions are mutually exclusive. Do not combine `--version`, `--stats`, `--update`, `--restart-worker`, `--logs`, `--defaults`, `--power`, `--module`, `--cadence`, or `--interval` with another action flag. `--feed` may be combined with an interval change.

#### Read and change feed polling

The `--interval` command reads or changes the shared polling default and per-feed overrides. Values are whole seconds from **1 to 1,800**. Omitting a feed override makes it follow the shared default.

```powershell
# Read the shared default and all three effective intervals / switch states
& $python .\checker_status.py --key $key --interval

# Set the shared default
& $python .\checker_status.py --key $key --interval 5

# Set one or more feed overrides; unrelated feeds keep their current settings
& $python .\checker_status.py --key $key --interval notices 300
& $python .\checker_status.py --key $key --interval placement 60 internship 600

# Clear an override so that feed follows the shared default again
& $python .\checker_status.py --key $key --interval internship default

# Change the shared default and overrides in the same request
& $python .\checker_status.py --key $key --interval 10 notices 300 placement default

# Change intervals and feed switches together
& $python .\checker_status.py --key $key --interval 10 --feed notices=off --feed internship_company=on

# Change only feed switches
& $python .\checker_status.py --key $key --feed notices=off --feed placement_company=off
& $python .\checker_status.py --key $key --feed notices=on --feed placement_company=on --feed internship_company=on

# Reset the shared default to 5 seconds, clear overrides, and enable all feeds
& $python .\checker_status.py --key $key --defaults
```

Interval and `--feed` names are case-insensitive: `notices`; `placement` or `placement_company`; `internship` or `internship_company`. Both placement names map to the same `placement_company` feed, and both internship names map to the same `internship_company` feed. For repeated switches, use `--feed NAME=on|off`. `--feed` can be used by itself or with an interval **change**, but not with an interval read or `--defaults`.

Per-feed overrides are stored in `.local-checker/feed-intervals.json`. A compatibility mirror in `settings.json` helps older adjacent runtimes preserve a safe schedule. If an older runtime cannot confirm a requested override, the CLI reports that rather than claiming the change was applied.

#### Master power: pause and resume the managed worker

```powershell
# Ask the Home Lab supervisor for its current applied power, module, and cadence state
& $python .\checker_status.py --key $key --power status

# Pause until someone turns it back on
& $python .\checker_status.py --key $key --power off

# Pause for a duration, in seconds; example is seven days
& $python .\checker_status.py --key $key --power off --for 604800

# Resume immediately
& $python .\checker_status.py --key $key --power on
```

The timed duration is **15 seconds to 2,592,000 seconds (30 days)**. The timer begins when the supervisor applies the request, not when the laptop queues it. `--power on` is an explicit resume and queues a catch-up cleanup sweep. Master-off pauses the worker's normal feeds, heartbeat, app-version checks, and Checker update checks. The supervisor remains alive to read the power mailbox; this does not stop Docker or the container. While master-paused, normal status/settings/stats/log/worker mailboxes cannot receive worker replies. The power mailbox and its cadence remain available. A separate Windows tray instance is unaffected.

#### Modules: turn individual Home Lab functions on or off

```powershell
# Ask the Home Lab supervisor for all applied module states and resume timers
& $python .\checker_status.py --key $key --module

# Turn a module off until it is turned on manually
& $python .\checker_status.py --key $key --module heartbeat off

# Turn it off temporarily; example is five days
& $python .\checker_status.py --key $key --module heartbeat off --for 432000

# Turn a module back on and cancel its pending resume timer
& $python .\checker_status.py --key $key --module heartbeat on
```

The accepted modules and effects are:

| Module | What it controls |
| --- | --- |
| `mailboxes` | Normal administrative status/settings/stats/log/worker mailbox handling while the service is active. The power mailbox remains the supervisor's control path. |
| `heartbeat` | Firestore host and public availability heartbeat publishing. |
| `app-versions` | Checks public Noticeboard/Placement releases and updates their Firestore minimum-build policies. |
| `checker-updates` | Checks for and installs Checker releases. |

Module aliases are described in the cadence table below and can also be used for `module`. A duration is valid only with `off`, from 15 seconds to 30 days; `on --for ...` is invalid. The timer begins when the supervisor applies the request. The supervisor schedules the resume and retries a failed Firestore read. If the module timer expires during master-off, its setting becomes on but remains inactive until master power resumes. Turning a module off is distinct from pausing the entire service.

#### Cadence: change how often background work runs

```powershell
# Ask the Home Lab supervisor for applied cadence values
& $python .\checker_status.py --key $key --cadence

# Set a cadence using a whole number of seconds
& $python .\checker_status.py --key $key --cadence power-mailbox 60
& $python .\checker_status.py --key $key --cadence mailboxes 30
& $python .\checker_status.py --key $key --cadence heartbeat 60
& $python .\checker_status.py --key $key --cadence app-versions 1800
& $python .\checker_status.py --key $key --cadence checker-updates 7200
```

Cadence values are whole seconds. The supported names, aliases, defaults, and limits are:

| Cadence | Accepted names | Default | Allowed range |
| --- | --- | ---: | ---: |
| Power mailbox while master-paused | `power-mailbox`, `power_mailbox` | 60 sec (1 min) | 15–3,600 sec (15 sec–60 min) |
| Active administrative mailboxes | `mailboxes`, `admin-mailboxes`, `admin_mailboxes` | 15 sec | 15–3,600 sec (15 sec–60 min) |
| Firestore heartbeat | `heartbeat` | 30 sec | 15–3,600 sec (15 sec–60 min) |
| App release-policy checks | `app-versions`, `app-version-checks`, `app_versions` | 300 sec (5 min) | 300–86,400 sec (5 min–24 hr) |
| Checker self-update checks | `checker-updates`, `self-updates`, `checker_updates` | 3,600 sec (1 hr) | 300–86,400 sec (5 min–24 hr) |

Cadence changes are acknowledged as queued, then applied by the supervisor. Run `--cadence` or `--power status` to ask the supervisor for the applied values. The active mailbox cadence controls normal command polling; the power-mailbox cadence controls how often the supervisor checks for a resume while master-paused. Fixed safety/watchdog loops are not remote cadence settings. Changing the heartbeat cadence also changes the freshness window used to interpret a healthy host.

#### Other accepted options and combinations

```powershell
# Specify another Firestore database (default: checker-status)
& $python .\checker_status.py --key $key --database checker-status --version

# Ask for usage and option descriptions
& $python .\checker_status.py --help
```

`--key PATH` is required for every remote command and must point to the authorized laptop service-account JSON. `--database NAME` is optional. Use `--power [status|on|off]`, `--module [NAME on|off]`, `--cadence [NAME SECONDS]`, and `--interval [DEFAULT [FEED SECONDS]...]`; omit values to query the Home Lab or read polling settings. `--for SECONDS` is accepted only with power off or module off. `--output PATH` is for `--logs recent|all`. `--feed` may be repeated, but only to change feed switches alone or alongside an interval setter. `--defaults` cannot be combined with `--feed`. These commands cannot be combined with unrelated action flags. Bare positional command forms are rejected.

Power, module, and cadence status requests are written to the shared `checker_status/homelab_control/mailboxes/power` document and wait for the running supervisor to reply with its applied state. They do not display laptop-side defaults as if they were live state. The request and reply IDs are visible in that document. If the document did not exist, the status query creates it as a mailbox request; the supervisor initializes and replies with its effective state. If no reply arrives, the supervisor may be stopped or Firestore may be unreachable. Configuration changes update the same shared document and return once queued; ask for status afterward to confirm application. Other status, stats, log, and settings requests use their named mailboxes and wait for a Home Lab response based on the active mailbox cadence.

## How managed Checker updates work

The supervisor checks the official Checker releases hourly by default. A remote command can request an immediate check. It validates and stages a release in an isolated worktree and Python environment before selecting it. Runtime-only changes are launched and health-checked by the installed bootstrap.

When an update changes the bootstrap file, a temporary updater starts a candidate bootstrap and checks worker progress and enabled service health. If the candidate is promoted, the updater backs up the existing `run_homelab.py`, installs the new one atomically, records restart confirmation state, and exits. The host/service manager must restart the fixed command. The installed bootstrap then observes the restarted service; after sustained health it confirms the update. If the handoff fails, Checker restores the previous bootstrap and runtime where possible.

Only one rotating bootstrap backup is kept at `.local-checker/bootstrap-backup.py`. Preserve `.local-checker` and the service key during recovery; deleting runtime state removes snapshots, settings, logs, and rollback metadata. The handoff tests emulate the process lifecycle on Linux; they cannot prove the behavior of a particular Docker entrypoint or restart policy. Verify those settings on the actual host.

## App release policies

The Home Lab can inspect the public Noticeboard V2 and Placement V2 GitHub releases and publish minimum app-version policies in `app_versions`. An app release is accepted only if it is stable, its tag and tagged `pubspec.yaml` version/build agree, and it has exactly one valid APK with a GitHub SHA-256 digest. The policy advances only when the new Android build is newer than the stored minimum. The apps need public access to their release repository and APK asset.

## Logs and troubleshooting

Checker writes separate worker, audit, supervisor, bootstrap, and update-helper logs under its runtime directory. Log timestamps and daily rotation labels use IST. Supervisor audit entries include power/module actions, requested cadence values, timed pause durations, and timer-expiry events; they avoid service-account keys, authorization headers, and command request payloads.

| Symptom | First checks |
| --- | --- |
| Feed request times out or returns 403 | Confirm that the host has an IITR-approved route to Channel i. Checker retains the previous snapshot and retries. |
| App reports Checker online but a feed is unavailable | Heartbeat indicates process status; it does not guarantee that every feed has succeeded. Check that feed’s health and logs. |
| Test push is accepted but no notification appears | Check the Firebase project, app topic/preferences, Android notification permission, and device connectivity. FCM acceptance is not proof of display. |
| Remote command gets no reply | Confirm the managed `run_homelab.py` service is active, Firestore is reachable, and the laptop credential can access its mailbox. |
| Update was queued but appears incomplete | Query `--version` or `--stats`; inspect update progress and the runtime, supervisor, bootstrap, and audit logs. |
| App does not recognize its latest release | Check the tag, tagged app version/build, APK count and digest, public download access, and the relevant `app_versions` document. |

The Home Lab logs diagnostic state locally. Remote log requests package retained logs in temporary Firestore chunks; archives exceeding configured size limits fail rather than returning a partial ZIP.

## Development and tests

Use Python 3.11 or newer for local development. Create an isolated environment, install dependencies, and run the unit suite:

```sh
python -m venv .venv
# Activate the environment, then:
python -m pip install -r requirements.txt
python -m unittest discover -s tests -v
```

Checker CI runs dependency checks, Python compilation, module import checks, and unit tests on Linux (Python 3.11 and 3.14) and Windows (Python 3.11). Linux coverage has a configured floor for core runtime modules. The release qualification matrix uses a disposable Firestore emulator and isolated lifecycle scenarios for mailboxes, rollback, worker behavior, and bootstrap handoff. Its test credentials are generated for the emulator; CI does not use production Firebase credentials, real FCM, or a live Home Lab.

Windows skips tests that require Linux process and file-permission behavior. CI’s Linux jobs run those tests. Emulator tests also skip in a plain local unit run unless a Firestore emulator and the test environment are configured. The lifecycle scenarios additionally require Linux and a published baseline release; see `tools/local_qualification.py` and `tests/lifecycle/qualify.py` for the supported qualification setup.

The workflow runs for branch pushes, pull requests targeting `main`, and manual dispatch. It does not run when a version tag is pushed; qualify the exact `main` commit before publishing a release. A separate `checks-passed` job requires the Linux, Windows, and complete release-qualification groups to succeed. The repository requires changes to `main` through a PR and the required check. A green branch run proves that commit passed; after merging, verify checks on the exact resulting `main` commit before creating a release.

## Keep private files private

Never commit or publish:

- Firebase service-account JSON files or FCM credentials.
- `.local-checker/` runtime state and `.venv/` environments.
- Local logs, exported log ZIP files, or generated qualification artifacts.

These local paths are ignored by Git. Keep keys outside the checkout, limit their IAM permissions to the required operations, and do not include them in screenshots or issue reports.

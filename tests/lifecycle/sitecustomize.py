"""Child-process network fixture, enabled only by the lifecycle runner's PYTHONPATH.

No application functions, health markers, clocks or process operations are mocked.
Firestore uses its real SDK/emulator; HTTP requests are routed to the local fixture.
"""
import json
import os
import sys
import urllib.parse
import urllib.request

if (os.environ.get("CHECKER_LIFECYCLE_URL") and os.path.basename(sys.argv[0]) in {
    "run_homelab.py", "runtime_supervisor.py", "bootstrap_updater.py", "run_local.py",
}):
    fixture = os.environ["CHECKER_LIFECYCLE_URL"]
    original_urlopen = urllib.request.urlopen

    def route(url):
        parsed = urllib.parse.urlsplit(url)
        if parsed.hostname in {"127.0.0.1", "localhost", "::1"}:
            return url
        return fixture + "/http?url=" + urllib.parse.quote(url, safe="")

    def urlopen(url, *args, **kwargs):
        if isinstance(url, urllib.request.Request):
            url = urllib.request.Request(
                route(url.full_url), data=url.data, headers=dict(url.header_items()),
                method=url.get_method(),
            )
        else:
            url = route(url)
        return original_urlopen(url, *args, **kwargs)

    urllib.request.urlopen = urlopen

    # The persistent launcher/supervisor must also work in an interpreter with
    # only the standard library. Third-party fixture imports belong only here.
    if os.path.basename(sys.argv[0]) == "run_local.py":
        import requests.sessions
        from firebase_admin import messaging

        original_request = requests.sessions.Session.request

        def request(self, method, url, **kwargs):
            return original_request(self, method, route(url), **kwargs)

        def send(message, dry_run=False, app=None):
            # Use the installed SDK's serializer and validation. Substitute only
            # final delivery; credentials never contact FCM.
            payload = messaging._MessagingService.encode_message(message)
            body = json.dumps({"message": payload, "validate_only": dry_run}).encode()
            req = urllib.request.Request(
                fixture + "/fcm", data=body, headers={"Content-Type": "application/json"},
            )
            with original_urlopen(req, timeout=10) as response:
                return json.load(response)["name"]

        requests.sessions.Session.request = request
        messaging.send = send

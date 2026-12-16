"""Create disposable credentials and emulator configuration; never reads real keys."""
import argparse
import json
from pathlib import Path

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa


def prepare(directory):
    directory = Path(directory).resolve()
    directory.mkdir(parents=True, exist_ok=True)
    root = Path(__file__).resolve().parents[1]
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    credential = directory / "service-account.json"
    credential.write_text(json.dumps({
        "type": "service_account", "project_id": "demo-checker-ci",
        "private_key_id": "emulator-only",
        "private_key": key.private_bytes(
            serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        ).decode(),
        "client_email": "checker-ci@demo-checker-ci.iam.gserviceaccount.com",
        "client_id": "100000000000000000000",
        "token_uri": "https://oauth2.googleapis.com/token",
    }), encoding="utf-8")
    credential.chmod(0o600)
    config = json.loads((root / "firebase.status.config").read_text())
    for database in config["firestore"]:
        database["rules"] = str((root / database["rules"]).resolve())
        if database.get("indexes"):
            database["indexes"] = str((root / database["indexes"]).resolve())
    config["emulators"] = {
        "firestore": {"host": "127.0.0.1", "port": 8080},
        "auth": {"host": "127.0.0.1", "port": 9099},
        "ui": {"enabled": False},
    }
    (directory / "firebase.json").write_text(json.dumps(config), encoding="utf-8")
    print(f"Prepared emulator-only files in {directory}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    prepare(parser.parse_args().directory)

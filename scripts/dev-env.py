"""Create local-only credentials on first use. Run from the repository root."""
import base64
import os
import secrets
from pathlib import Path

path = Path(".env.flashflow")
if not path.exists():
    with os.fdopen(os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w") as config:
        for name in ("INVENTORY_PASSWORD", "ORDERS_PASSWORD", "PAYMENT_PASSWORD", "JWT_SECRET"):
            value = base64.b64encode(secrets.token_bytes(32)).decode()
            config.write(f"{name}={value}\n")

# The local Prometheus container only needs scrape access. Rotate this short-lived token on startup.
import json
import hmac
import hashlib
import time

config = dict(line.split("=",1) for line in path.read_text().splitlines())
def segment(data):
    return base64.urlsafe_b64encode(data).rstrip(b"=")

claims = {"sub":"prometheus","iss":"flashflow-local","scope":"metrics","exp":int(time.time())+86400}
message = b".".join(segment(json.dumps(obj).encode()) for obj in ({"alg":"HS256","typ":"JWT"},claims))
signature = hmac.digest(base64.b64decode(config["JWT_SECRET"]), message, hashlib.sha256)
Path("infra/.metrics-token").write_bytes(message+b"."+segment(signature))

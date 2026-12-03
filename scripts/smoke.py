"""Exercise sale, queue and order APIs against an already running local deployment."""
import base64
import concurrent.futures
import datetime
import hashlib
import hmac
import json
import os
from pathlib import Path
import time
import urllib.error
import urllib.request
import uuid

BASE = os.getenv("FLASHFLOW_URL", "http://localhost:18080")
SECRET = dict(line.split("=", 1) for line in Path(".env.flashflow").read_text().splitlines())["JWT_SECRET"]

def encoded(data):
    return base64.urlsafe_b64encode(data).rstrip(b"=")

def jwt(subject, scope):
    claims = dict(sub=subject, scope=scope, iss="flashflow-local", exp=int(time.time()) + 900)
    parts = [encoded(json.dumps(value).encode()) for value in (dict(alg="HS256", typ="JWT"), claims)]
    signature = hmac.digest(base64.b64decode(SECRET), b".".join(parts), hashlib.sha256)
    return b".".join(parts + [encoded(signature)]).decode()

def api(path, token, body=None, headers=None):
    req = urllib.request.Request(BASE + path, None if body is None else json.dumps(body).encode(),
        {"Authorization": "Bearer " + token, "Content-Type": "application/json", **(headers or {})})
    with urllib.request.urlopen(req, timeout=8) as response:
        return json.load(response)

def wait_ready():
    token = jwt("probe","customer")
    for _ in range(80):
        try:
            api("/v1/sales/00000000-0000-0000-0000-000000000000", token)
        except urllib.error.HTTPError as error:
            if error.code == 404:
                return
        except OSError:
            pass
        time.sleep(1)
    raise RuntimeError("Inventory did not become ready through the gateway")

def smoke():
    wait_ready()
    admin = jwt("admin", "admin")
    now = datetime.datetime.now(datetime.timezone.utc)
    sale = api("/v1/admin/sales", admin, dict(product="Demo", opensAt=now.isoformat(),
        closesAt=(now + datetime.timedelta(minutes=10)).isoformat(), quantity=1, priceMinor=125))["saleId"]

    def compete(i):
        user = jwt("buyer-" + str(i), "customer")
        path = f"/v1/sales/{sale}/queue"
        ticket = api(path, user, {})["ticketId"]
        assert api(path, user, {})["ticketId"] == ticket
        for _ in range(60):
            status = api(path + "/" + ticket, user)
            if status["status"] == "ADMITTED":
                break
            time.sleep(0.3)
        headers = {"X-Admission-Token": status["admissionToken"], "Idempotency-Key": str(uuid.uuid4())}
        body = dict(saleId=sale, quantity=1)
        order = api("/v1/orders", user, body, headers)
        assert api("/v1/orders", user, body, headers)["orderId"] == order["orderId"]
        for _ in range(90):
            status = api(order["statusUrl"], user)["status"]
            if status in ("CONFIRMED","CANCELLED"):
                return status
            time.sleep(1)
        raise AssertionError("Saga stalled in " + status)

    with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
        outcomes = list(pool.map(compete, range(3)))
    stock = api("/v1/sales/" + sale, admin)
    sold = 0 if os.getenv("PAYMENT_MODE") == "DECLINE" else 1
    assert outcomes.count("CONFIRMED") == sold, outcomes
    assert (stock["available"],stock["reserved"],stock["sold"]) == (1-sold,0,sold), stock
    print("Order outcomes", outcomes, "final available/reserved/sold", 1-sold,0,sold)

if __name__ == "__main__":
    smoke()

"""Run destructive fault injections only against the disposable local FlashFlow services."""
import datetime
import subprocess
import time
import urllib.error
import uuid
from smoke import api, jwt, wait_ready

dc = ["docker","compose","--env-file",".env.flashflow","-f","infra/compose.yml"]
wait_ready()
now = datetime.datetime.now(datetime.timezone.utc)
admin = jwt("admin","admin")
user = jwt("queue-owner","customer")
other = jwt("other","customer")
sale = api("/v1/admin/sales",admin,dict(product="Queue fault fixture",opensAt=now.isoformat(),
    closesAt=(now+datetime.timedelta(minutes=10)).isoformat(),quantity=1,priceMinor=100))["saleId"]

def expect(code, operation):
    try:
        operation()
    except urllib.error.HTTPError as error:
        assert error.code == code, (error.code,code)
        return
    raise AssertionError(f"Expected HTTP {code}")

path = f"/v1/sales/{sale}/queue"
ticket = api(path,user,{})["ticketId"]
expect(404,lambda: api(path+"/"+ticket,other))
second = api(path,other,{})["ticketId"]
assert api(path+"/"+second,other)["position"] == "2"
token = api(path+"/"+ticket,user)["admissionToken"]
headers = {"Idempotency-Key":str(uuid.uuid4()),"X-Admission-Token":token}
body = {"saleId":sale,"quantity":1}
expect(403, lambda: api("/v1/orders",other,body,headers))
order = api("/v1/orders",user,body,headers)
expect(404,lambda: api(order["statusUrl"],other))
expect(409,lambda: api("/v1/orders",user,dict(body,quantity=2),headers))
subprocess.run(dc+["pause","redis"],check=True)
try:
    expect(503,lambda: api("/v1/sales/"+sale,user))
finally:
    subprocess.run(dc+["unpause","redis"],check=True)
for _ in range(45):
    if api(order["statusUrl"],user)["status"] == "CONFIRMED": break
    time.sleep(1)
else: raise AssertionError("Order failed to recover")
# Republish the exact messages as if the relay lost its published marker after broker ACK.
for service in ("orders","inventory","payment"):
    query = "update outbox set published_at=null where order_id='" + order["orderId"] + "';"
    subprocess.run(dc+["exec","-T",service+"-db","psql","-v","ON_ERROR_STOP=1","-U",service,"-c",query],check=True)
time.sleep(3)
assert api(order["statusUrl"],user)["status"]=="CONFIRMED"
stock = api("/v1/sales/"+sale,user)
assert (stock["sold"],stock["reserved"],stock["available"]) == (1,0,0)
payment_path = "/v1/payments/" + order["orderId"]
expect(403,lambda: api(payment_path,user))
payment = api(payment_path,admin)
callback = dict(orderId=order["orderId"],outcome="PaymentSucceeded",amountMinor=payment["amountMinor"])
api("/v1/admin/payments/callback",admin,callback)
expect(409,lambda: api("/v1/admin/payments/callback",admin,dict(callback,outcome="PaymentFailed")))
assert payment == api(payment_path,admin)
print("Verified administrator payment access and callback replay")
print("Verified ticket ownership, FIFO, token binding, idempotency conflict, Redis outage and duplicate outbox replay")

"""Create an authenticated fixture and report per-status request latency at a fixed arrival rate."""
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
import argparse
import datetime
import json
import math
import os
from pathlib import Path
import subprocess
import time
import urllib.error
from smoke import api, jwt, wait_ready

parser = argparse.ArgumentParser()
parser.add_argument("--label", required=True)
parser.add_argument("--gatling", action="store_true")
parser.add_argument("--rate", type=int, default=120)
parser.add_argument("--seconds", type=int, default=10)
args = parser.parse_args()
wait_ready()
admin = jwt("fixture","admin")
customer = jwt("load-customer","customer")
now = datetime.datetime.now(datetime.timezone.utc)
sale = api("/v1/admin/sales",admin,dict(product="Load fixture",opensAt=now.isoformat(),
    closesAt=(now + datetime.timedelta(hours=1)).isoformat(),quantity=10,priceMinor=1))["saleId"]

if args.gatling:
    subprocess.run(["./mvnw","-B","-ntp","-pl","load-tests","gatling:test",
        "-Dgatling.simulationClass=io.flashflow.load.GatewaySimulation"],
        env={**os.environ,"BUYER_TOKEN":customer,"SALE_ID":sale},check=True)
    raise SystemExit(0)

def request():
    started = time.monotonic()
    try:
        api("/v1/sales/" + sale,customer)
        status = "200"
    except urllib.error.HTTPError as failure:
        status = str(failure.code)
    except OSError:
        status = "transport_error"
    return status, (time.monotonic()-started)*1000

def run(seconds):
    with ThreadPoolExecutor(max_workers=36) as pool:
        started = time.monotonic()
        requests = []
        for i in range(seconds*args.rate):
            time.sleep(max(0,started + i/args.rate - time.monotonic()))
            requests.append(pool.submit(request))
        results = [f.result() for f in requests]
    return results,time.monotonic()-started

run(3)
results, elapsed = run(args.seconds)
groups = defaultdict(list)
for status, latency in results:
    groups[status].append(latency)
stats = {}
for status, values in groups.items():
    values.sort()
    stats[status] = dict(count=len(values), rps=round(len(values)/elapsed,2),
        **{"p"+str(q)+"_ms":round(values[math.ceil(q/100*len(values))-1],3) for q in (50,95,99)})
record = dict(label=args.label,elapsed=elapsed,offered_per_second=args.rate,status=stats)
print(json.dumps(record))
path = Path("docs/benchmarks") / ("gateway-"+args.label+".json")
path.write_text(json.dumps(record,indent=2)+"\n")

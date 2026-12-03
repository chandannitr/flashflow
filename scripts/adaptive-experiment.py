"""Replay ten-second latency windows against the Redis controller with a deterministic clock."""
import json
from pathlib import Path
import subprocess
import uuid
dc = ["docker","compose","--env-file",".env.flashflow","-f","infra/compose.yml","exec","-T","redis","redis-cli","--raw"]
source = Path("api-gateway/src/main/resources/adaptive.lua").read_text()
clock = "tonumber(redis.call('TIME')[1])"
assert source.count(clock) == 1
source = source.replace(clock, "tonumber(ARGV[14])")
key = "ff:experiment:" + uuid.uuid4().hex
rows=[]
for interval, latency in enumerate([80]*3+[450]*3+[80]+[80]*42):
    error = int(interval == 6)
    wrapper = "local function observe()\n"+source+"\nend\nlocal rate=observe()\nfor i=2,rate*10 do observe() end\nreturn rate"
    rate=int(subprocess.check_output(dc+["EVAL",wrapper,"1",key,str(latency),str(error),"100","250","2","20","80","5","3","10","10","10","100",str(10000+interval*10)],text=True))
    rows.append(dict(interval=interval,downstream_ms=latency,error_percent=100*error,static_per_second=100,adaptive_per_second=rate,
                     static_rejected=0,adaptive_rejected=(100-rate)*10))
assert min(r["adaptive_per_second"] for r in rows)==40 and rows[-1]["adaptive_per_second"]==100
Path("docs/benchmarks/adaptive.json").write_text(json.dumps(rows,indent=2)+"\n")
print("Minimum",min(row["adaptive_per_second"] for row in rows),"ending",rows[-1]["adaptive_per_second"])

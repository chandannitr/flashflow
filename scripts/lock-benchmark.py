"""Measure stock contention on disposable hot-row fixtures in the local database."""
import json
import subprocess
import time
import uuid
from pathlib import Path
dc = ["docker","compose","--env-file",".env.flashflow","-f","infra/compose.yml","exec","-T","inventory-db"]
def sql(text):
    return subprocess.run(dc+["psql","-XAtq","-v","ON_ERROR_STOP=1","-U","inventory"],input=text,text=True,
                          capture_output=True,check=True).stdout.strip()
results = []
for strategy in ("conditional","pessimistic","optimistic"):
    table = "bench_" + uuid.uuid4().hex
    sql(f"create table {table}(id int primary key, remaining int check(remaining>=0), version int);"
        f"insert into {table} values(1,100000,0)")
    update = f"update {table} set remaining=remaining-1,version=version+1 where id=1 and remaining>0"
    statement = {
        "conditional": update+";",
        "pessimistic": f"begin;\nselect remaining from {table} where id=1 for update;\n"+update+";\ncommit;",
        "optimistic": f"select version as snapshot from {table} where id=1 \\gset\n"+update+" and version=:snapshot;"
    }[strategy]
    remote = "/tmp/" + table + ".sql"
    try:
        subprocess.run(dc+["tee",remote], input=statement,text=True,stdout=subprocess.DEVNULL,check=True)
        proc = subprocess.Popen(dc+["pgbench","-U","inventory","-n","-c","24","-j","4","-t","100",
                                    "-f",remote,"inventory"],stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        waits = []
        while proc.poll() is None:
            waits.append(int(sql("select count(*) from pg_stat_activity where application_name='pgbench' and wait_event_type='Lock'")))
            time.sleep(.05)
        stdout, stderr = proc.communicate()
        if proc.returncode: raise RuntimeError(stderr)
        successes = int(sql(f"select 100000-remaining from {table}"))
        assert successes == 2400 if strategy != "optimistic" else 0 < successes <= 2400
        results.append(dict(strategy=strategy,clients=24,attempts=2400,committed=successes,peak_waiters=max(waits,default=0),
                       pgbench=stdout.strip().splitlines()))
    finally:
        sql(f"drop table {table}")
plan = sql("explain (analyze,buffers) select * from outbox where published_at is null order by sequence_id limit 32")
Path("docs/benchmarks/locking.json").write_text(json.dumps(dict(results=results,outbox_plan=plan),indent=2)+"\n")
for row in results: print(row["strategy"],row["committed"],"of",row["attempts"],"peak waiters",row["peak_waiters"])

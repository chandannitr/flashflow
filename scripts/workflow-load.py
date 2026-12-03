"""Exercise the durable Saga from the committed-order boundary on a local Compose stack."""
import argparse
import json
import subprocess
import time
import uuid

parser = argparse.ArgumentParser()
parser.add_argument("--orders", type=int, default=100)
parser.add_argument("--stock", type=int, default=1)
parser.add_argument("--restart-order", action="store_true")
args = parser.parse_args()
if not 0 < args.stock <= args.orders <= 100000:
    parser.error("require 0 < stock <= orders <= 100000")
compose = ["docker","compose","--env-file",".env.flashflow","-f","infra/compose.yml"]
sale = str(uuid.uuid4())

def sql(service, statement):
    return subprocess.run(compose + ["exec","-T",service+"-db","psql","-XAtq","-v","ON_ERROR_STOP=1",
            "-U",service,"-d",service],input=statement,text=True,capture_output=True,check=True).stdout.strip()

sql("inventory", f"""insert into sales(id,product,opens_at,closes_at,price_minor,total,available)
    values ('{sale}','Workflow load',now(),now()+interval '2 hours',125,{args.stock},{args.stock})""")
started = time.monotonic()
sql("orders", f"""
with created as (
    insert into orders(id,subject,sale_id,request_key,quantity,status)
    select gen_random_uuid(), 'load-'||i,'{sale}','load',1,'PENDING' from generate_series(1,{args.orders}) as i
    returning id, sale_id
), commands as (select *, gen_random_uuid() as eid from created)
insert into outbox(event_id,order_id,topic,payload)
select eid,id,'inventory.commands.v1', json_build_object('schemaVersion',1,'eventId',eid,'orderId',id,
    'saleId',sale_id,'quantity',1,'amountMinor',0,'type','ReserveInventory','occurredAt',now())::text from commands;
""")
if args.restart_order:
    subprocess.run(compose + ["restart","orders"],check=True)
deadline = started + 1200
while time.monotonic() < deadline:
    confirmed, cancelled = map(int,sql("orders",f"""select count(*) filter(where status='CONFIRMED'),
            count(*) filter(where status='CANCELLED') from orders where sale_id='{sale}'""").split("|"))
    if confirmed + cancelled == args.orders:
        break
    time.sleep(1)
else:
    raise RuntimeError("Orders did not reach terminal states")
stock = sql("inventory", f"select available,reserved,sold,total from sales where id='{sale}'")
committed = int(sql("inventory", f"select count(*) from reservations where sale_id='{sale}' and state='COMMITTED'"))
assert confirmed == committed == args.stock and stock == f"0|0|{args.stock}|{args.stock}", (confirmed,committed,stock)
records = sql("orders",f"select id,status from orders where sale_id='{sale}'").splitlines()
states = dict(row.split("|") for row in records)
ids = list(states)
charges = set()
for offset in range(0,len(ids),200):
    values = ",".join("'" + str(uuid.UUID(id)) + "'" for id in ids[offset:offset+200])
    charges.update(sql("payment","select order_id from payments where outcome='PaymentSucceeded' and not refunded and order_id in ("+values+")").splitlines())
assert len(ids) == args.orders
assert charges == {id for id,state in states.items() if state == "CONFIRMED"}
paid = len(charges)
print(json.dumps(dict(charged=paid,sale=sale,orders=args.orders,confirmed=confirmed,cancelled=cancelled,
        inventory=stock,seconds=round(time.monotonic()-started,3),restarted=args.restart_order)))

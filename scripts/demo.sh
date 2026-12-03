#!/usr/bin/env bash
# FlashFlow Demo Script - Run this to demonstrate key features
set -euo pipefail

echo "╔══════════════════════════════════════════════════════════════╗"
echo "║                    FlashFlow Demo                             ║"
echo "║     Distributed Flash-Sale Engine with Rate Limiting         ║"
echo "╚══════════════════════════════════════════════════════════════╝"
echo

# 1. Start stack
echo "▶ Starting FlashFlow stack..."
python3 scripts/dev-env.py
docker compose --env-file .env.flashflow -f infra/compose.yml up -d
echo "⏳ Waiting for services to be healthy..."
sleep 15

# 2. Run smoke test
echo
echo "═══════════════════════════════════════════════════════════════"
echo "1️⃣  SMOKE TEST - Complete Sale Flow"
echo "═══════════════════════════════════════════════════════════════"
python3 scripts/smoke.py

# 3. Demonstrate rate limiting
echo
echo "═══════════════════════════════════════════════════════════════"
echo "2️⃣  RATE LIMITING - Gateway Token Bucket"
echo "═══════════════════════════════════════════════════════════════"
echo "Making 60 requests to /v1/sales/{id} (limit: 50/sec)..."
for i in {1..60}; do
    python3 -c "
from smoke import api, jwt, wait_ready
wait_ready()
admin = jwt('admin','admin')
now = __import__('datetime').datetime.now(__import__('datetime').timezone.utc)
sale = api('/v1/admin/sales', admin, dict(product='Demo', opensAt=now.isoformat(), closesAt=(now+__import__('datetime').timedelta(minutes=10)).isoformat(), quantity=1, priceMinor=100))['saleId']
token = jwt('buyer','customer')
import urllib.request, json
for i in range(60):
    req = urllib.request.Request('http://localhost:18080/v1/sales/'+sale, headers={'Authorization': 'Bearer '+token})
    try:
        with urllib.request.urlopen(req, timeout=2) as r:
            print(f'  Request {i+1}: {r.status}')
    except urllib.error.HTTPError as e:
        print(f'  Request {i+1}: {e.code} (Retry-After: {e.headers.get(\"Retry-After\", \"N/A\")})')
        break
"
done

# 4. Demonstrate concurrent inventory (100 buyers, 1 item)
echo
echo "═══════════════════════════════════════════════════════════════"
echo "3️⃣  CONCURRENT INVENTORY - 100 Buyers, 1 Item (Zero Overselling)"
echo "═══════════════════════════════════════════════════════════════"
python3 scripts/workflow-load.py --orders 100 --stock 1

# 5. Demonstrate crash recovery
echo
echo "═══════════════════════════════════════════════════════════════"
echo "4️⃣  CRASH RECOVERY - Orders Service Restart Mid-Saga"
echo "═══════════════════════════════════════════════════════════════"
python3 scripts/workflow-load.py --orders 100 --stock 1 --restart-order

# 6. Failure injection
echo
echo "═══════════════════════════════════════════════════════════════"
echo "5️⃣  FAILURE INJECTION - Redis Outage, Duplicate Replay"
echo "═══════════════════════════════════════════════════════════════"
python3 scripts/failure-checks.py

# 7. Show metrics
echo
echo "═══════════════════════════════════════════════════════════════"
echo "6️⃣  OBSERVABILITY - Prometheus Metrics"
echo "═══════════════════════════════════════════════════════════════"
echo "Prometheus: http://localhost:19090"
echo "Grafana:    http://localhost:13000 (admin / \$(grep INVENTORY_PASSWORD .env.flashflow | cut -d= -f2))"
echo
echo "Key queries:"
echo "  - Request rate: sum by(service,status)(rate(http_server_requests_seconds_count[1m]))"
echo "  - Stock levels: flashflow_inventory_{sold,available,reserved}"
echo "  - Outbox age:   flashflow_outbox_oldest_seconds"
echo "  - Saga stuck:   flashflow_saga_stuck"

echo
echo "╔══════════════════════════════════════════════════════════════╗"
echo "║  Demo complete! Run 'docker compose --env-file .env.flashflow ║"
echo "║  -f infra/compose.yml down -v' to clean up                   ║"
echo "╚══════════════════════════════════════════════════════════════╝"

# FlashFlow Operations Guide

## Service Endpoints

| Service | Port | Health | Metrics | Key Endpoints |
|---------|------|--------|---------|---------------|
| Gateway | 8080 | `/actuator/health` | `/actuator/prometheus` | `/v1/sales/{id}`, `/v1/sales/{id}/queue` |
| Admission | 8080 | `/actuator/health` | `/actuator/prometheus` | `/v1/sales/{id}/queue`, `/v1/sales/{id}/queue/{ticket}` |
| Orders | 8080 | `/actuator/health` | `/actuator/prometheus` | `/v1/orders`, `/v1/orders/{id}` |
| Inventory | 8080 | `/actuator/health` | `/actuator/prometheus` | `/v1/sales/{id}`, `/v1/admin/sales` |
| Payment | 8080 | `/actuator/health` | `/actuator/prometheus` | `/v1/payments/{id}`, `/v1/admin/payments/callback` |

All endpoints require `Authorization: Bearer <JWT>` except admin endpoints which require `scope=admin`.

---

## Authentication

JWT tokens signed with HS256 using `JWT_SECRET`. Claims:
- `sub` — subject (user ID)
- `scope` — `customer` or `admin`
- `iss` — `flashflow-local`
- `exp` — expiration (Unix timestamp)

Example using `scripts/smoke.py`:
```python
from smoke import jwt
token = jwt("buyer-1", "customer")  # customer scope
admin = jwt("admin", "admin")        # admin scope
```

---

## Sale Lifecycle

1. **Create Sale** (admin)
   ```
   POST /v1/admin/sales
   {
     "product": "Flash Sale Item",
     "opensAt": "2026-12-01T10:00:00Z",
     "closesAt": "2026-12-01T11:00:00Z",
     "quantity": 100,
     "priceMinor": 999
   }
   → 201 { "saleId": "uuid" }
   ```

2. **Join Queue** (customer)
   ```
   POST /v1/sales/{saleId}/queue
   → 202 { "ticketId": "uuid", "position": 1 }
   ```

3. **Poll for Admission** (customer)
   ```
   GET /v1/sales/{saleId}/queue/{ticketId}
   → 200 { "status": "WAITING", "position": 1 }
   → 200 { "status": "ADMITTED", "admissionToken": "uuid" }
   ```

4. **Place Order** (customer)
   ```
   POST /v1/orders
   Headers: X-Admission-Token: <token>, Idempotency-Key: <uuid>
   { "saleId": "uuid", "quantity": 1 }
   → 201 { "orderId": "uuid", "statusUrl": "/v1/orders/{id}" }
   ```

5. **Check Order Status** (customer)
   ```
   GET /v1/orders/{id}
   → 200 { "status": "PENDING" | "RESERVED" | "PAYMENT_PENDING" | "CONFIRMED" | "CANCELLED" }
   ```

---

## Admin Operations

### Inventory Snapshot
```
GET /v1/sales/{saleId}
→ 200 { "saleId": "...", "available": 50, "reserved": 10, "sold": 40, "total": 100 }
```

### Payment Callback (simulate provider)
```
POST /v1/admin/payments/callback
{ "orderId": "uuid", "outcome": "PaymentSucceeded", "amountMinor": 999 }
→ 200 { "paymentId": "uuid", "outcome": "PaymentSucceeded" }
```

---

## Monitoring

### Prometheus Queries

| Metric | Query |
|--------|-------|
| Request rate by service/status | `sum by(service,status)(rate(http_server_requests_seconds_count[1m]))` |
| Stock levels | `flashflow_inventory_{sold,available,reserved}` |
| Order outcomes | `flashflow_orders_{confirmed,cancelled,pending}` |
| Outbox age (seconds) | `flashflow_outbox_oldest_seconds` |
| Saga stuck workflows | `flashflow_saga_stuck` |
| Payment outcomes | `flashflow_payments_{succeeded,failed,unknown}` |
| Active DB connections | `hikaricp_connections_active` |
| JVM heap | `jvm_memory_used_bytes{area="heap"}` |

### Grafana Dashboard

Import `infra/grafana/dashboards/commerce.json` or access at `http://localhost:13000` (admin / configured password).

---

## Scaling

### Inventory (Stateless, Scalable)
```sh
docker compose --env-file .env.flashflow -f infra/compose.yml up -d --scale inventory=3
```
- Each instance connects to same PostgreSQL and Kafka
- Row-level locks in PostgreSQL serialize reservations
- No sticky sessions required

### Gateway (Shared Redis)
```sh
docker compose --env-file .env.flashflow -f infra/compose.yml up -d --scale gateway=3
```
- All replicas share Redis rate limit state
- NGINX edge proxy load balances
- Virtual threads recommended for high concurrency

### Admission (Single Instance for FIFO)
- Redis sorted set queue guarantees FIFO order
- Scaling requires Redis cluster with hash tagging

---

## Failure Recovery

### Service Restart
Services resume from durable state:
- Orders: Kafka consumer offset + outbox replay
- Inventory: PostgreSQL state + Kafka consumer offset
- Payment: PostgreSQL state + Kafka consumer offset

### Redis Outage
- Gateway: Fail-closed (503) for rate limit decisions
- Admission: Fail-closed (503) for queue operations
- No inventory corruption (PostgreSQL authoritative)

### Kafka Outage
- Services queue outbox events locally
- Relay publishes on recovery
- Consumer lag alerts in Grafana

### Database Outage
- Service health checks fail
- Kubernetes/liveness probe restarts container
- Data preserved in PVC

---

## Configuration Reference

### Environment Variables

| Variable | Service | Default | Description |
|----------|---------|---------|-------------|
| `JWT_SECRET` | All | Required | HS256 signing key |
| `REDIS_HOST` | All | `redis` | Redis hostname |
| `KAFKA_SERVERS` | Orders, Inventory, Payment | `kafka:9092` | Kafka bootstrap |
| `DATABASE_URL` | Each | Required | JDBC URL |
| `DB_USER` / `DB_PASSWORD` | Each | Required | DB credentials |
| `QUEUE_CAPACITY` | Admission | 1000 | Max waiting tickets |
| `QUEUE_RATE` | Admission | 100 | Admissions per second |
| `GATEWAY_CAPACITY` | Gateway | 100 | Rate limit capacity |
| `GATEWAY_RATE` | Gateway | 50 | Rate limit refill/sec |
| `GATEWAY_ADAPTIVE_ENABLED` | Gateway | false | Enable AIMD controller |
| `SPRING_THREADS_VIRTUAL_ENABLED` | All | false | Use virtual threads |
| `PAYMENT_MODE` | Payment | `SUCCESS` | `SUCCESS` or `DECLINE` |

### Rate Limit Policies (Spring Boot)

```properties
# Fixed window
flashguard.policies.api.algorithm=FIXED_WINDOW
flashguard.policies.api.capacity=100
flashguard.policies.api.window=1s

# Token bucket (distributed)
flashguard.policies.api.algorithm=REDIS_TOKEN_BUCKET
flashguard.policies.api.capacity=100
flashguard.policies.api.refill-per-second=50
```

---

## Troubleshooting

### High Latency
1. Check Redis latency: `redis-cli --latency`
2. Check DB connections: `hikaricp_connections_active` in Grafana
3. Check Kafka consumer lag: `kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group orders --describe`

### 503 Errors
1. Redis reachable? `redis-cli ping`
2. Rate limit exceeded? Check `http_server_requests_seconds_count{status="429"}`
3. Circuit breaker open? Check `resilience4j_circuitbreaker_state`

### Orders Stuck in PENDING
1. Check Kafka consumer running: `docker logs flashflow-orders-1 | grep "consumer"`
2. Check outbox relay: `flashflow_outbox_oldest_seconds` in Grafana
3. Check inventory reservation topic: `kafka-console-consumer.sh --topic inventory.commands.v1`

### Inventory Overselling
- **Impossible by design**: PostgreSQL conditional update `WHERE available >= qty`
- Verify: `SELECT available + reserved + sold FROM sales WHERE id = ?` — always equals `total`

---

## Logs and Debugging

```sh
# Service logs
docker compose --env-file .env.flashflow -f infra/compose.yml logs -f orders

# Kafka topics
docker compose --env-file .env.flashflow -f infra/compose.yml exec -T kafka kafka-topics --bootstrap-server localhost:9092 --list

# Database queries
docker compose --env-file .env.flashflow -f infra/compose.yml exec -T inventory-db psql -U inventory -d inventory -c "SELECT * FROM sales;"
```

---

## Security Notes

- Development JWT secret rotated daily by `dev-env.py`
- No TLS in local Compose (use reverse proxy in production)
- All inter-service communication authenticated via JWT
- Admin endpoints require `scope=admin`
- Payment callback validated by admin token
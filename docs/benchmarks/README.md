# FlashFlow Benchmarks

This directory contains all benchmark results, scripts, and analysis.

## Files

| File | Description |
|------|-------------|
| `PERFORMANCE_INCIDENT_REPORT.md` | Full incident report with all measurements |
| `adaptive.json` | Adaptive rate controller experiment results |
| `locking.json` | Database lock contention benchmark (pgbench) |
| `gatling/` | Gatling HTML reports (generated) |

## Running Benchmarks

### JMH Microbenchmarks (Algorithm Throughput)
```sh
cd benchmarks
../mvnw clean compile test-compile -q
java -cp "$(../mvnw dependency:build-classpath -Dmdep.outputFile=/dev/stdout -q):target/classes:target/test-classes" \
  org.openjdk.jmh.Main AlgorithmBenchmark -f 1 -wi 3 -i 5 -t 1 -t 4 -t 8
```

### Gatling Load Tests (HTTP Gateway)
```sh
# Start services first
python3 scripts/dev-env.py
docker compose --env-file .env.flashflow -f infra/compose.yml up -d

# Hot sale scenario
python3 scripts/gateway-load.py --label hot-sale --rate 120 --seconds 30 --gatling

# Burst scenario
python3 scripts/gateway-load.py --label burst --rate 500 --seconds 10 --gatling

# Sustained scenario
python3 scripts/gateway-load.py --label sustained --rate 20 --seconds 60 --gatling
```

### Custom Load Tests (Python)
```sh
# Burst test
python3 scripts/gateway-load.py --label burst --rate 500 --seconds 10

# Sustained test
python3 scripts/gateway-load.py --label sustained --rate 20 --seconds 60
```

### Database Lock Contention
```sh
python3 scripts/lock-benchmark.py
```
Outputs `docs/benchmarks/locking.json` with pgbench results for conditional, pessimistic, and optimistic locking strategies.

### Adaptive Rate Controller
```sh
python3 scripts/adaptive-experiment.py
```
Outputs `docs/benchmarks/adaptive.json` with AIMD controller behavior under latency/error injection.

### Workflow Load Test
```sh
python3 scripts/workflow-load.py --orders 10000 --stock 1000
python3 scripts/workflow-load.py --orders 100 --stock 1 --restart-order
```

### Failure Injection
```sh
python3 scripts/failure-checks.py
```

## Key Results Summary

### Algorithm Throughput (ops/sec, higher is better)

| Algorithm | 1 Thread | 4 Threads | 8 Threads | Best Strategy |
|-----------|----------|-----------|-----------|---------------|
| FixedWindow | 78M | 16M | 15M | LOCK/MONITOR |
| SlidingWindowLog | 83M | 21M | 23M | CAS/MONITOR |
| SlidingWindowCounter | 22M | 8M | 10M | CAS |
| TokenBucket | 87M | 36M | 37M | LOCK |
| LeakyBucket | 71M | 23M | 19M | MONITOR |

### Gateway Latency (ms, lower is better)

| Scenario | Threads | p50 | p95 | p99 | Throughput |
|----------|---------|-----|-----|-----|------------|
| Hot Sale | Platform | 3 | 10 | 177 | 683 req/s |
| Hot Sale | Virtual | 2 | 5 | 20 | 1,207 req/s |
| Burst | Platform | 3.7 | 87 | 366 | 50 req/s |
| Burst | Virtual | 2.9 | 5.6 | 8 | 50 req/s |
| Sustained | Platform | 5.7 | 9 | 12 | 20 req/s |
| Saturated | Virtual | 5.7 | 8.5 | 11.5 | 20 req/s |

### Database Contention (24 clients, 100 txns each)

| Strategy | Success Rate | Peak Waiters |
|----------|--------------|--------------|
| Conditional Update | 100% | 15-23 |
| Pessimistic Lock | 100% | 21-23 |
| Optimistic Lock | 15-16% | 22 |

### Adaptive Controller

| Condition | Rate | Rejection |
|-----------|------|-----------|
| Baseline (80ms) | 100/s | 0% |
| Degraded (450ms) | 64/s | 36% |
| Error spike (100%) | 40/s | 60% |
| Recovery (80ms) | 100/s | 0% |

## Environment

- **Hardware:** MacBook Pro, Apple Silicon, 16GB RAM
- **OS:** macOS 15 (Darwin 25.6.0)
- **JDK:** Temurin 21.0.11
- **Docker:** Docker Desktop 4.x
- **Containers:** 10 services + 3 databases + Kafka + Redis + Prometheus + Grafana

## Reproducing Results

All benchmarks are deterministic and reproducible:

1. `./mvnw -B -Pintegration verify` — builds all modules and runs integration tests
2. `python3 scripts/dev-env.py` — generates fresh secrets
3. `docker compose --env-file .env.flashflow -f infra/compose.yml up -d` — starts stack
4. Run any benchmark script
5. `docker compose --env-file .env.flashflow -f infra/compose.yml down -v` — clean teardown

Results may vary by ±10-20% depending on hardware, but relative comparisons (virtual vs platform threads, algorithm rankings) are consistent.
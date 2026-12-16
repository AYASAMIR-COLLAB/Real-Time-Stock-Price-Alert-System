# Final Performance Verification

## 1. Objective

Verify the final matching engine performance
using Redis 7, which is the Redis major version
selected for the shared Laravel Docker environment.

The benchmark evaluates sustained throughput,
trigger latency, event processing consistency
and matching correctness.

## 2. Test Environment

- Test Date: December 13, 2026
- Operating System: Windows
- Node.js: v24.15.0
- Redis Version: 7.4.12
- Docker Image: redis:7-alpine
- Docker Container: stock-redis7-test
- Redis Port: 6382
- Redis Logical Database: 3
- AOF Persistence: Enabled
- Base Commit: 6a2f258

Run ID:

    b5e46828-e6ce-4bcd-81c4-719846dbb794

## 3. Benchmark Configuration

| Parameter | Value |
|---|---:|
| Stock Symbols | 5,000 |
| Initial Active Alerts | 100,000 |
| Alerts per Symbol | 20 |
| Initial Above Alerts | 50,000 |
| Initial Below Alerts | 50,000 |
| Target Updates per Second | 5,000 |
| Target Duration | 60 seconds |
| Expected Price Events | 300,000 |
| Expected Trigger Events | 600 |
| Expected Above Triggers | 300 |
| Expected Below Triggers | 300 |

PostgreSQL startup warm-up and Redis index
reconciliation were disabled to isolate the
matching engine performance path.

The benchmark database was empty before testing.

## 4. Alert Seeding

| Metric | Result |
|---|---:|
| Seeded Alerts | 100,000 |
| Seeding Time | 2,577.13 ms |
| Stock Symbols | 5,000 |

All initial alerts were successfully indexed.

## 5. Sustained Throughput Results

| Metric | Result |
|---|---:|
| Published Price Events | 300,000 |
| Publishing Time | 60,010.34 ms |
| Target Publishing Rate | 5,000/sec |
| Actual Publishing Rate | 4,999.14/sec |
| Processing Rate During Publishing | 4,999.14/sec |
| Overall Processing Rate | 4,999.07/sec |
| Acknowledged After Publishing | 300,000 |
| Final Acknowledged Events | 300,000 |
| Completion Rate | 100.00% |

The measured processing rate during publishing
achieved approximately 99.98% of the target.

The publishing duration exceeded the target
duration by 10.34 milliseconds.

## 6. Stream Backlog and Recovery

| Metric | Result |
|---|---:|
| Maximum Sampled Backlog | 0 |
| Backlog After Publishing | 0 |
| Drain Time | 0.00 ms |
| Remaining Unread Events | 0 |
| Remaining Pending Events | 0 |
| Final Consumer Group Lag | 0 |

All 60 reported measurement points showed
equal published and acknowledged event counts.

No backlog was observed at the sampled points.

## 7. Trigger Correctness

| Metric | Expected | Actual |
|---|---:|---:|
| Trigger Events | 600 | 600 |
| Above Triggers | 300 | 300 |
| Below Triggers | 300 | 300 |
| Missing Triggers | 0 | 0 |
| Unexpected Triggers | 0 | 0 |
| Duplicate Triggers | 0 | 0 |
| Remaining Active Alerts | 99,400 | 99,400 |
| Remaining Above Alerts | 49,700 | 49,700 |
| Remaining Below Alerts | 49,700 | 49,700 |

Correctness Status: PASS

## 8. Redis Price-to-Trigger Latency

| Metric | Result |
|---|---:|
| Samples | 600 |
| Minimum | 2 ms |
| Mean | 6.97 ms |
| P50 | 7 ms |
| P95 | 9 ms |
| P99 | 15 ms |
| Maximum | 18 ms |
| Samples Below 1,000 ms | 600/600 |
| Latency Target Compliance | 100.00% |

The maximum observed trigger latency was
98.2% below the 1,000 ms reference threshold.

Trigger Latency Status: PASS

## 9. Comparison with Previous Redis 8 Benchmark

| Metric | Redis 8 | Redis 7 |
|---|---:|---:|
| Initial Active Alerts | 100,000 | 100,000 |
| Stock Symbols | 5,000 | 5,000 |
| Published Events | 300,000 | 300,000 |
| Seeding Time (ms) | 2,304.10 | 2,577.13 |
| Publishing Time (ms) | 60,007.79 | 60,010.34 |
| Processing Rate/sec | 4,999.35 | 4,999.14 |
| Overall Processing Rate/sec | 4,999.27 | 4,999.07 |
| Minimum Latency (ms) | 2 | 2 |
| Mean Latency (ms) | 5.56 | 6.97 |
| P50 Latency (ms) | 5 | 7 |
| P95 Latency (ms) | 7 | 9 |
| P99 Latency (ms) | 9 | 15 |
| Maximum Latency (ms) | 13 | 18 |
| Correct Trigger Events | 600 | 600 |
| Missing Trigger Events | 0 | 0 |
| Duplicate Trigger Events | 0 | 0 |
| Maximum Sampled Backlog | 0 | 0 |
| Completion Rate | 100% | 100% |

Both benchmark runs demonstrated sustained
processing close to 5,000 updates per second.

These are descriptive comparisons between
individual benchmark runs, not controlled
statistical comparisons of Redis versions.

## 10. Independent Environment Verification

The benchmark initially displayed an outdated
hardcoded connection message mentioning port 6380.

The actual Redis environment was independently
verified using Redis CLI commands.

Redis 7, database 3:

| Verification | Actual Result |
|---|---:|
| Price Stream XLEN | 300,000 |
| Notification Stream XLEN | 600 |
| Price Consumer Count | 1 |
| Entries Read | 300,000 |
| Pending Events | 0 |
| Consumer Group Lag | 0 |

The corresponding price stream did not exist
in Redis 8, database 0.

EXISTS result: 0

This confirms that the benchmark was performed
using Redis 7 on port 6382 and logical database 3.

The connection logging statement was updated
to display the configured host, port and database.

## 11. Cumulative Functional Verification

| Verification | Result |
|---|---:|
| Redis 7 Test Suites | 13 |
| Redis 7 Successful Checks | 87/87 |
| Redis 8 Test Suites | 13 |
| Redis 8 Successful Checks | 87/87 |
| Failed Checks | 0 |
| Configuration Protection | PASS |
| Concurrent Alert Creation | PASS |

Functional verification was completed during
the preceding test stages.

## 12. Reproduction

Run from the matching-engine directory.

Configure:

    BENCHMARK_REDIS_URL=redis://127.0.0.1:6382/3
    POSTGRES_WARMUP_ENABLED=false
    REDIS_RECONCILIATION_ENABLED=false

Execute:

    node benchmarks/sustainedLoadBenchmark.js

Use an isolated benchmark Redis database.

Benchmark data are retained for inspection.

Do not run the benchmark against a shared
development or production Redis instance.

## 13. Modified Files

- benchmarks/sustainedLoadBenchmark.js
- benchmarks/FINAL_PERFORMANCE_RESULTS.md

The benchmark now supports configurable
Redis connection URLs and dynamic connection logging.

No matching engine algorithm changes were
required during this stage.

## 14. Limitations

- The benchmark used 100,000 active alerts,
  not five million actual users.

- The measured throughput was approximately
  5,000 updates per second, rather than
  strictly exceeding 5,000 updates per second.

- The benchmark duration was approximately
  60 seconds.

- The trigger density was 600 triggers across
  300,000 price updates.

- Backlog measurements were sampled and do
  not establish that instantaneous backlog
  was zero at every moment.

- PostgreSQL warm-up and concurrent live
  alert creation were not included in this
  sustained performance benchmark.

- Laravel API and Notification Service
  were not connected during the benchmark.

- Price-to-trigger latency does not represent
  complete end-to-end notification latency.

- AOF was enabled, but crash durability
  and full Redis failure recovery were
  not evaluated during this benchmark.

## 15. Conclusion

The matching engine successfully completed
the final sustained load benchmark using Redis 7.

It processed all 300,000 price events with
a measured throughput of 4,999.14 updates
per second during publishing.

All 600 expected alerts were triggered
correctly without missing, unexpected or
duplicate trigger events.

All measured trigger latency samples were
below one second, with a maximum of 18 ms.

The results support proceeding to Docker
packaging and end-to-end integration testing.

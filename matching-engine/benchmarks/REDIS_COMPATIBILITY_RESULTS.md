# Redis 7 and Redis 8 Compatibility Testing

## 1. Objective

Verify matching engine compatibility with
Redis 7 and Redis 8 using the same functional,
reliability, recovery and integration tests.

Redis 7 compatibility is required for integration
with the Laravel Docker environment.

## 2. Test Environment

- Test Date: December 13, 2026
- Operating System: Windows
- Node.js: v24.15.0
- Redis 7 Version: 7.4.12
- Redis 8 Version: 8.12.0
- PostgreSQL Version: 16
- Base Commit: 886b917

## 3. Docker Configuration

| Container | Port | Purpose |
|---|---:|---|
| redis1 | 6379 | Development |
| stock-benchmark-redis | 6380 | Redis 8 benchmarks |
| stock-reconciliation-redis | 6381 | Redis 8 reconciliation |
| stock-redis7-test | 6382 | Redis 7 compatibility |
| stock-benchmark-postgres | 5433 | PostgreSQL integration |

Redis 7 was deployed using the redis:7-alpine
Docker image with AOF persistence enabled.

## 4. Implementation Changes

The compatibility implementation includes:

- Configurable Redis benchmark URLs.
- Preservation of existing default benchmark URLs.
- Logical database isolation.
- Startup configuration protection.
- Cross-version regression verification.

No changes to the matching algorithms or
Lua scripts were required for Redis 7
functional compatibility.

## 5. Benchmark Environment Variables

BENCHMARK_REDIS_URL controls general tests.

RECONCILIATION_REDIS_URL controls startup
index reconciliation tests.

Redis 7 configuration:

    BENCHMARK_REDIS_URL=redis://127.0.0.1:6382/0
    RECONCILIATION_REDIS_URL=redis://127.0.0.1:6382/1

Default Redis 8 configuration:

    BENCHMARK_REDIS_URL=redis://127.0.0.1:6380
    RECONCILIATION_REDIS_URL=redis://127.0.0.1:6381

## 6. Configuration Protection

The matching engine rejects startup reconciliation
when PostgreSQL warm-up is disabled.

Invalid configuration:

    POSTGRES_WARMUP_ENABLED=false
    REDIS_RECONCILIATION_ENABLED=true

Observed result:

    Matching Engine Error: Redis reconciliation
    requires PostgreSQL warm-up

Exit Code: 1

Configuration Protection: PASS

## 7. Compatibility Test Results

| Test Suite | Redis 7 | Redis 8 |
|---|---:|---:|
| Unit Testing | 9/9 | 9/9 |
| Functional Testing | 7/7 | 7/7 |
| Reliability Testing | 6/6 | 6/6 |
| Recovery Testing | 5/5 | 5/5 |
| Warm-up Testing | 5/5 | 5/5 |
| Batch Processing | 5/5 | 5/5 |
| Fast Batch Processing | 5/5 | 5/5 |
| PostgreSQL Integration | 6/6 | 6/6 |
| Automatic Startup | 8/8 | 8/8 |
| Legacy Payload Compatibility | 7/7 | 7/7 |
| Historical Replay | 8/8 | 8/8 |
| Startup Reconciliation | 8/8 | 8/8 |
| Total | 79/79 | 79/79 |

Each test run includes nine Redis-independent
unit checks and seventy functional and
integration checks.

## 8. Redis 7 Results

Total Test Suites: 12
Passed Test Suites: 12
Total Test Checks: 79
Passed Test Checks: 79
Failed Test Checks: 0

## 9. Redis 7 Recovery Metrics

| Metric | Result |
|---|---:|
| Recovered Events | 30 |
| Remaining Pending Events | 0 |
| Duplicate Trigger Events | 0 |
| Complete Batch Size | 250 |
| Failed Batch Messages Recovered | 3 |
| Fast Batch Price Events | 75 |
| Fast Batch Recovered Events | 2 |

## 10. PostgreSQL Integration Metrics

| Metric | Result |
|---|---:|
| Initial Warm-up | 6.39 ms |
| Repeated Warm-up | 4.65 ms |
| Automatic Startup Warm-up | 6.05 ms |
| Restart Warm-up | 6.02 ms |
| Duplicate Trigger Events | 0 |

## 11. Redis 7 Reconciliation Metrics

| Metric | Result |
|---|---:|
| Initial Reconciliation Time | 3.02 ms |
| Initial Warm-up Time | 6.04 ms |
| Combined Time | 9.06 ms |
| Restart Reconciliation Time | 1.10 ms |
| Restart Warm-up Time | 5.10 ms |
| Restart Combined Time | 6.20 ms |
| Stale Alerts Removed | 2 |
| Orphan Indexes Removed | 1 |
| Active Alerts Rebuilt | 2 |
| Published Trigger Events | 2 |
| Incorrect Trigger Events | 0 |
| Duplicate Trigger Events | 0 |
| Preserved Trigger Tombstones | 3 |

## 12. Logical Database Isolation

Redis 7 database inspection:

    db0:keys=47
    db1:keys=6

Database 0 was used for general tests.

Database 1 was used for reconciliation
testing to isolate index rebuilding.

AOF configuration:

    appendonly
    yes

## 13. Verified Redis Features

The tested scenarios verified:

- Redis Streams.
- Consumer Groups.
- Pending Entries.
- XAUTOCLAIM recovery.
- Batch acknowledgements.
- Sorted Sets.
- Hash-based alert metadata.
- Lua-based atomic trigger operations.
- SCAN-based key discovery.
- UNLINK-based index removal.
- Trigger tombstone preservation.
- Logical database selection.
- Legacy event compatibility.

## 14. Modified Files

- src/index.js
- benchmarks/optimizedFunctional.js
- benchmarks/reliabilityTest.js
- benchmarks/recoveryTest.js
- benchmarks/warmupTest.js
- benchmarks/batchProcessingTest.js
- benchmarks/fastBatchTest.js
- benchmarks/postgresWarmupTest.js
- benchmarks/postgresStartupTest.js
- benchmarks/legacyPayloadTest.js
- benchmarks/historicalReplayTest.js
- benchmarks/reconciliationTest.js

## 15. Limitations

- Compatibility was verified on the specific
  Redis versions used during testing.

- Functional compatibility does not establish
  sustained throughput under production load.

- Warm-up and reconciliation measurements
  used small controlled datasets.

- AOF configuration was verified, but full
  Redis crash and persistence recovery
  were not tested in this stage.

- Concurrent alert creation and cross-stream
  ordering require further testing.

- Actual Laravel and Notification Service
  end-to-end integration remains pending.

## 16. Conclusion

The matching engine successfully completed
the functional and integration test suites
on Redis 7 and Redis 8.

Redis 7.4.12 is compatible with the tested
matching engine functionality.

The results support proceeding to integration
with the Laravel Redis 7 Docker environment,
subject to final performance verification
and end-to-end system testing.

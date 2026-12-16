# Full Startup Index Reconciliation

## 1. Objective

Rebuild derived Redis alert indexes from
PostgreSQL during matching engine startup
while preserving streams, consumer groups,
pending events and trigger tombstones.

PostgreSQL remains the authoritative source
of active alert records.

## 2. Test Environment

- Test Date: December 13, 2026
- Operating System: Windows
- Node.js: v24.15.0
- PostgreSQL: 16
- PostgreSQL Port: 5433
- Reconciliation Redis Port: 6381
- Base Commit: 77fd1ae

An independent Redis container named
stock-reconciliation-redis was created
to isolate reconciliation testing from
existing development and benchmark data.

## 3. Implementation

The reconciliation implementation includes:

- Configurable startup index rebuilding.
- PostgreSQL schema preflight validation.
- Incremental Redis key scanning using SCAN.
- Batched index removal using UNLINK.
- PostgreSQL-based active alert reconstruction.
- Trigger tombstone preservation.
- Existing stream preservation.
- Consumer group preservation.
- Pending event recovery.
- Startup ordering validation.

The implementation does not use FLUSHALL
or FLUSHDB.

## 4. Configuration

The following environment variable controls
startup reconciliation:

    REDIS_RECONCILIATION_ENABLED=false

Reconciliation requires PostgreSQL warm-up
to be enabled.

| Warm-up | Reconciliation | Behaviour |
|---|---|---|
| false | false | Redis-only operation |
| true | false | PostgreSQL warm-up |
| true | true | Full index reconciliation |
| false | true | Configuration error |

## 5. Redis Key Management

| Redis Data | Action |
|---|---|
| alerts:SYMBOL:above | Rebuild |
| alerts:SYMBOL:below | Rebuild |
| alerts:SYMBOL:data | Rebuild |
| alerts:SYMBOL:triggered | Preserve |
| Alert Stream | Preserve |
| Price Stream | Preserve |
| Notification Stream | Preserve |
| Consumer Groups | Preserve |
| Pending Events | Preserve |
| Unrelated Keys | Preserve |

## 6. Test Results

| Test Case | Result |
|---|---|
| Database preflight preserves existing indexes | PASS |
| Reconciliation and warm-up startup ordering | PASS |
| Inactive, missing and orphan index removal | PASS |
| Active indexes rebuilt from PostgreSQL | PASS |
| Tombstone and unrelated key preservation | PASS |
| Streams preserved and pending events recovered | PASS |
| Correct matching after full index rebuild | PASS |
| Repeated reconciliation without duplicate triggers | PASS |

Total Tests: 8
Passed: 8
Failed: 0

## 7. Initial Startup Metrics

| Metric | Result |
|---|---:|
| Scanned Redis Keys | 5 |
| Removed Index Keys | 3 |
| Reconciliation Time | 2.55 ms |
| PostgreSQL Active Alerts | 3 |
| Stored Alerts | 2 |
| Skipped Alerts | 1 |
| Warm-up Time | 11.31 ms |
| Combined Reconciliation and Warm-up Time | 13.86 ms |

## 8. Restart Metrics

| Metric | Result |
|---|---:|
| Scanned Redis Keys | 2 |
| Removed Index Keys | 0 |
| Reconciliation Time | 1.41 ms |
| PostgreSQL Active Alerts | 3 |
| Stored Alerts | 0 |
| Skipped Alerts | 3 |
| Warm-up Time | 5.64 ms |
| Combined Reconciliation and Warm-up Time | 7.05 ms |

The combined timings exclude connection
establishment, consumer recovery and
other startup operations.

## 9. Correctness Metrics

| Metric | Result |
|---|---:|
| Stale Alerts Removed | 2 |
| Orphan Indexes Removed | 1 |
| Active Alerts Rebuilt | 2 |
| Published Trigger Events | 2 |
| Incorrect Trigger Events | 0 |
| Duplicate Trigger Events | 0 |
| Remaining Active Alerts | 0 |
| Preserved Trigger Tombstones | 3 |
| Stream Preservation | PASS |
| Database Preflight | PASS |
| Startup Ordering | PASS |

## 10. Price Matching Verification

| Current Price | Expected Result | Actual Result |
|---|---|---|
| 90.00 | No trigger | No trigger |
| 195.00 | No trigger | No trigger |
| 310.00 | Trigger alert 991001 | Correct |
| 360.00 | Trigger alert 991004 | Correct |
| 400.00 after restart | No duplicate | Correct |

## 11. Database Preflight Protection

The matching engine was started using
a PostgreSQL schema without an alerts table.

The engine reported the missing table
and terminated before index removal.

Existing Redis indexes remained unchanged.

## 12. Stream and Recovery Verification

The reconciliation test verified preservation
of the original alert, price and notification
stream entries.

One pending historical alert event and one
pending price event were recovered.

The historical inactive alert was rejected
using PostgreSQL validation.

## 13. Regression Testing

| Test Suite | Passed | Failed |
|---|---:|---:|
| Unit Testing | 9 | 0 |
| Functional Testing | 7 | 0 |
| Reliability Testing | 6 | 0 |
| Recovery Testing | 5 | 0 |
| Warm-up Testing | 5 | 0 |
| Batch Processing Testing | 5 | 0 |
| Fast Batch Testing | 5 | 0 |
| PostgreSQL Integration | 6 | 0 |
| Automatic Startup Testing | 8 | 0 |
| Legacy Payload Compatibility | 7 | 0 |
| Historical Replay Testing | 8 | 0 |
| Startup Reconciliation | 8 | 0 |
| Total | 79 | 0 |

## 14. Reproduction

Run from the matching-engine directory.

Ensure that the isolated reconciliation Redis
and benchmark PostgreSQL containers are running.

Configure DB_PASSWORD using a local
environment variable.

    node benchmarks/reconciliationTest.js

## 15. Limitations

- Reconciliation requires exclusive ownership
  of the matching engine index namespace.

- Only one matching engine instance should
  perform reconciliation.

- Index rebuilding is not globally atomic.

- Database preflight cannot prevent failures
  occurring later during warm-up.

- A failed rebuild may leave incomplete
  indexes until successful recovery.

- The test used a small controlled dataset.

- Large-scale startup reconciliation has
  not yet been benchmarked.

- Configuration rejection when reconciliation
  is enabled without warm-up requires an
  explicit integration test.

- Redis 7 compatibility remains pending.

- Concurrent alert creation and cross-stream
  ordering require further validation.

- Full Redis data loss and downstream
  notification recovery remain outside
  the scope of this test.

## 16. Conclusion

The matching engine successfully rebuilt
its derived Redis alert indexes from
PostgreSQL in the tested scenarios.

Stale and orphan indexes were removed,
while streams, unrelated keys and trigger
tombstones were preserved.

All eight reconciliation checks passed.

The reconstructed indexes produced
the expected trigger events without
incorrect or duplicate notifications.

# Historical Replay and Stale Alert Protection

## 1. Objective

Prevent historical Redis Stream events from
reactivating alerts that are no longer active
in PostgreSQL.

PostgreSQL acts as the authoritative source
of alert status and current alert data.

## 2. Test Environment

- Test Date: December 13, 2026
- Operating System: Windows
- Node.js: v24.15.0
- PostgreSQL: 16
- PostgreSQL Driver: pg 8.23.1
- PostgreSQL Port: 5433
- Redis Benchmark Port: 6380
- Base Commit: 90e238c

All tests were performed using isolated
benchmark environments.

## 3. Implementation

The implementation introduces:

- PostgreSQL alert lookup by primary key.
- Validation of incoming alert.created events.
- Current database values overriding historical data.
- Protection against triggered alert reactivation.
- Protection against cancelled alert reactivation.
- Protection against nonexistent database alerts.
- Targeted stale Redis index removal.
- Pending message preservation on database failure.
- Retry after database recovery.
- Redis-only mode compatibility.

The PostgreSQL connection pool remains available
during integrated engine operation.

No PostgreSQL queries were added to the
price matching path.

## 4. Modified Files

| File | Action |
|---|---|
| src/alertRepository.js | Modified |
| src/alertValidation.js | Created |
| src/alertConsumer.js | Modified |
| src/startupWarmup.js | Modified |
| src/index.js | Modified |
| benchmarks/postgresStartupTest.js | Updated |
| benchmarks/historicalReplayTest.js | Created |

## 5. Alert Validation Rules

| Database Status | Behaviour |
|---|---|
| active | Store current database values |
| triggered | Reject reactivation |
| cancelled | Reject reactivation |
| not found | Remove stale indexes |
| Query failure | Preserve pending message |

Existing Redis trigger tombstones are preserved.

## 6. Historical Replay Test Results

| Test Case | Result |
|---|---|
| Current database values override historical data | PASS |
| Triggered alert replay without tombstone | PASS |
| Cancelled alert replay protection | PASS |
| Missing database alert protection | PASS |
| Stale index removal prevents incorrect triggers | PASS |
| Database failure preserves pending event | PASS |
| Successful retry after database recovery | PASS |
| Redis-only compatibility | PASS |

Total Tests: 8
Passed: 8
Failed: 0

## 7. Validation Metrics

| Metric | Result |
|---|---:|
| Stale Alerts Removed | 3 |
| Incorrect Trigger Events | 0 |
| Remaining Pending Events | 0 |
| Remaining Active Alerts | 3 |
| PostgreSQL Validation | PASS |
| PostgreSQL Session Preservation | PASS |

## 8. Database Failure Simulation

A temporary PostgreSQL table was renamed
to simulate a failed alert lookup.

The matching engine preserved the unacknowledged
Redis Stream message.

The table was restored and the pending
message was processed successfully.

A dedicated PostgreSQL connection was reserved
throughout this test to preserve the temporary
table and its database session.

The PostgreSQL backend PID was checked
before and after the simulated failure.

This connection reservation applies to the
test environment, not the production pool.

## 9. Updated PostgreSQL Startup Testing

The startup test was updated to ensure that
alert.created events have corresponding
PostgreSQL records.

| Metric | Result |
|---|---:|
| Startup Tests Passed | 8 |
| Startup Tests Failed | 0 |
| Database Active Alerts | 3 |
| Inactive Alerts Excluded | 1 |
| Stream Alerts Processed | 1 |
| Initial Warm-up Time | 6.39 ms |
| Restart Warm-up Time | 7.90 ms |
| Published Trigger Events | 2 |
| Duplicate Trigger Events | 0 |
| Remaining Active Redis Alerts | 1 |
| Remaining Pending Events | 0 |

Startup ordering and restart protection
were successfully verified.

## 10. Regression Testing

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
| Total | 71 | 0 |

## 11. Reproduction

Run from the matching-engine directory.

Ensure the isolated PostgreSQL and Redis
benchmark containers are running.

Configure DB_PASSWORD using a local
environment variable.

    node benchmarks/historicalReplayTest.js
    node benchmarks/postgresStartupTest.js

## 12. Limitations

- Stale index removal currently occurs when
  the corresponding alert event is processed.

- Full startup reconciliation of all Redis
  alert indexes remains pending.

- Concurrent alert creation and price
  matching require further testing.

- Database validation and Redis updates
  are not a single distributed transaction.

- The simulated database failure was a
  query failure, not a complete network outage.

- Redis 7 compatibility remains pending.

- Sustained throughput has not been
  re-benchmarked after these changes.

- Actual Laravel and Notification Service
  integration remains pending.

## 13. Conclusion

The matching engine successfully validates
incoming alert events against PostgreSQL.

Historical events cannot reactivate inactive
or nonexistent database alerts in the
tested scenarios.

All eight historical replay checks passed.

No incorrect trigger events were generated,
and failed database queries preserved pending
messages for subsequent retry.

The implementation maintains Redis-based
price matching without introducing database
queries into the price processing path.

# PostgreSQL Integration and Automatic Startup Warm-up

## 1. Objective

Integrate the matching engine with PostgreSQL
to automatically retrieve active alerts during
startup and restore their Redis indexes before
processing incoming price events.

## 2. Test Environment

- Test Date: December 13, 2026
- Operating System: Windows
- Node.js: v24.15.0
- PostgreSQL: 16
- PostgreSQL Driver: pg 8.23.1
- PostgreSQL Test Port: 5433
- Redis Benchmark Port: 6380
- Test Database: stock_alerts_test

The PostgreSQL schema was based on the schema
provided by the Laravel development team.

All tests were performed using isolated
PostgreSQL and Redis environments.

## 3. Implementation

The PostgreSQL integration includes:

- PostgreSQL connection pooling.
- Database connection validation.
- Active alert retrieval.
- Keyset pagination.
- Read-only repeatable-read transactions.
- Database-to-event field mapping.
- Safe integer validation for alert and user IDs.
- Decimal price retrieval as strings.
- Batched Redis warm-up.
- Configurable automatic startup warm-up.
- Initial alert stream catch-up.
- Startup failure handling.

## 4. Database Field Mapping

| PostgreSQL Field | Matching Engine Field |
|---|---|
| id | alert_id |
| user_id | user_id |
| symbol | symbol |
| target_price | target_price |
| direction | direction |
| status | Active alert filtering |

Only alerts with status equal to active
are retrieved during the PostgreSQL warm-up.

## 5. Startup Configuration

Automatic PostgreSQL warm-up is controlled
through the environment variable:

    POSTGRES_WARMUP_ENABLED

When disabled, the matching engine operates
in Redis-only mode.

When enabled, the matching engine prepares
consumer groups, connects to PostgreSQL,
loads active alerts, and waits for the initial
alert stream catch-up before starting
price processing.

## 6. PostgreSQL Integration Tests

| Test Case | Result |
|---|---|
| PostgreSQL connection | PASS |
| Active alerts filtering and pagination | PASS |
| Field mapping and numeric safety | PASS |
| PostgreSQL to Redis warm-up | PASS |
| Matching PostgreSQL-loaded alerts | PASS |
| Repeated warm-up and duplicate protection | PASS |

Total Tests: 6
Passed: 6
Failed: 0

### Integration Test Metrics

| Metric | Result |
|---|---:|
| Database Alerts | 4 |
| Active Alerts Loaded | 3 |
| Inactive Alerts Excluded | 1 |
| Initial Warm-up Time | 5.38 ms |
| Repeated Warm-up Time | 4.69 ms |
| Triggered Alerts | 2 |
| Remaining Active Alerts | 1 |
| Duplicate Trigger Events | 0 |

## 7. Automatic Startup Integration Tests

The startup integration tests executed
the actual matching engine as an independent
Node.js process.

An isolated PostgreSQL schema was created
for each benchmark execution.

| Test Case | Result |
|---|---|
| Startup with PostgreSQL disabled | PASS |
| Automatic PostgreSQL warm-up | PASS |
| Active alert filtering | PASS |
| Initial alert catch-up and startup ordering | PASS |
| Triggering PostgreSQL-loaded alerts | PASS |
| Triggering Redis Stream alerts | PASS |
| Restart and duplicate protection | PASS |
| PostgreSQL connection failure | PASS |

Total Tests: 8
Passed: 8
Failed: 0

## 8. Startup Test Metrics

| Metric | Result |
|---|---:|
| Database Active Alerts | 2 |
| Inactive Alerts Excluded | 1 |
| Stream Alerts Processed | 1 |
| Initial Startup Warm-up | 8.24 ms |
| Restart Warm-up | 5.90 ms |
| Published Trigger Events | 2 |
| Duplicate Trigger Events | 0 |
| Remaining Active Redis Alerts | 1 |
| Remaining Pending Events | 0 |

## 9. Startup Ordering

The observed startup sequence was:

1. Connect to Redis.
2. Prepare Redis consumer groups.
3. Connect to PostgreSQL.
4. Retrieve active alerts.
5. Populate Redis alert indexes.
6. Start the alert consumer.
7. Complete the initial alert catch-up.
8. Start the price consumer.
9. Process matching price events.

All startup ordering assertions passed
under the tested workload.

## 10. Restart and Duplicate Protection

The matching engine was stopped and restarted
while Redis data was preserved.

Previously triggered alerts were replayed
through PostgreSQL warm-up and Redis Streams.

No additional duplicate trigger events
were published.

## 11. Database Failure Handling

The matching engine was started using
a nonexistent PostgreSQL database.

The engine reported the database error
and terminated with exit code 1.

Price processing did not start.

Database failure handling: PASS.

## 12. Regression Testing

| Test Suite | Passed | Failed |
|---|---:|---:|
| Unit Tests | 9 | 0 |
| Functional Tests | 7 | 0 |
| Reliability Tests | 6 | 0 |
| Recovery Tests | 5 | 0 |
| Warm-up Tests | 5 | 0 |
| Batch Processing Tests | 5 | 0 |
| Fast Batch Tests | 5 | 0 |
| PostgreSQL Integration Tests | 6 | 0 |
| Automatic Startup Tests | 8 | 0 |
| Total | 56 | 0 |

All previously implemented test suites
passed following the PostgreSQL changes.

## 13. Reproduction

Run from the matching-engine directory.

Ensure that the isolated Redis and
PostgreSQL benchmark containers are running.

Configure DB_PASSWORD using a local
environment variable.

    npm ci
    npm test
    node benchmarks/postgresWarmupTest.js
    node benchmarks/postgresStartupTest.js

## 14. Limitations

- Tests used an isolated PostgreSQL database
  rather than the actual Laravel database.

- Startup warm-up timings were measured
  using small test datasets.

- Large-scale PostgreSQL startup warm-up
  requires additional benchmarking.

- Redis data was preserved during restart
  and duplicate protection testing.

- Full recovery following complete Redis
  data loss has not been validated.

- Historical alert replay and stale Redis
  data reconciliation require further testing.

- Initial catch-up does not guarantee strict
  ordering across independent Redis Streams.

- Concurrent alert creation and price
  processing require additional testing.

- Legacy payload field compatibility
  remains pending.

- Redis 7 compatibility remains pending.

- Full end-to-end integration with Laravel
  and the Notification Service remains pending.

- Safe integer validation rejects IDs
  outside the JavaScript safe integer range.

- Redis Sorted Set scores do not guarantee
  exact decimal representation for every
  possible DECIMAL(18,6) value.

## 15. Conclusion

The matching engine successfully integrates
with PostgreSQL and supports configurable
automatic startup warm-up.

All six PostgreSQL integration checks and
eight automatic startup checks passed.

The engine correctly loaded active alerts,
excluded inactive alerts from the database
snapshot, completed the initial alert
catch-up, and processed matching price events.

Duplicate protection remained effective
during the tested restart scenario.

A total of 56 automated test checks passed
across the implemented test suites.

Further validation will be performed during
the shared Docker Compose integration.

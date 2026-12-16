# Concurrent Alert Creation Testing

## 1. Objective

Verify that the matching engine can receive,
validate, index and trigger newly created alerts
while price updates are continuously published.

## 2. Test Environment

- Test Date: December 13, 2026
- Operating System: Windows
- Node.js: v24.15.0
- Redis 7: 7.4.12
- Redis 8: 8.12.0
- PostgreSQL: 16
- Base Commit: 2c8e228

## 3. Test Isolation

Redis 7:

    redis://127.0.0.1:6382/2

Redis 8:

    redis://127.0.0.1:6380/2

Each test uses a unique PostgreSQL schema,
stock symbol and Redis Stream names.

Existing development and benchmark data
remain unaffected.

## 4. Test Scenario

The matching engine starts with an empty
PostgreSQL alert table.

Continuous neutral price updates are published
before new alerts are created.

Twenty active alert records are inserted into
PostgreSQL, followed by their alert.created events.

The matching engine validates each event
against PostgreSQL before indexing it.

## 5. Test Parameters

| Parameter | Value |
|---|---:|
| New Alerts | 20 |
| Above Alerts | 10 |
| Below Alerts | 10 |
| Neutral Price | 200.00 |
| Above Target | 250.00 |
| Below Target | 150.00 |
| Above Trigger Price | 260.00 |
| Below Trigger Price | 140.00 |

## 6. Test Cases

| Test Case | Redis 7 | Redis 8 |
|---|---|---|
| Empty engine startup | PASS | PASS |
| Continuous price publishing | PASS | PASS |
| Live PostgreSQL alert creation | PASS | PASS |
| Correct indexing and database values | PASS | PASS |
| Premature trigger protection | PASS | PASS |
| Above and below matching | PASS | PASS |
| Duplicate replay protection | PASS | PASS |
| Final stream consistency | PASS | PASS |

## 7. Actual Results

| Metric | Redis 7 | Redis 8 |
|---|---:|---:|
| Passed Tests | 8 | 8 |
| Failed Tests | 0 | 0 |
| New Alerts Created | 20 | 20 |
| Above Alerts Triggered | 10 | 10 |
| Below Alerts Triggered | 10 | 10 |
| Background Price Updates | 95 | 85 |
| Total Price Updates | 100 | 90 |
| Published Trigger Events | 20 | 20 |
| Unique Triggered Alerts | 20 | 20 |
| Premature Trigger Events | 0 | 0 |
| Duplicate Trigger Events | 0 | 0 |
| Missing Trigger Events | 0 | 0 |
| Remaining Active Redis Alerts | 0 | 0 |
| Remaining Pending Events | 0 | 0 |
| Remaining Stream Lag | 0 | 0 |

## 8. Timing Results

| Operation | Redis 7 | Redis 8 |
|---|---:|---:|
| Empty Startup Warm-up | 9.17 ms | 5.90 ms |
| Alert Creation and Indexing | 78.61 ms | 62.68 ms |

The measured creation and indexing duration
includes PostgreSQL insertion, Redis event
publication, database validation, Redis indexing
and test condition polling.

These measurements do not represent API
response latency or end-to-end notification
delivery latency.

The observed difference between Redis versions
cannot establish a general performance advantage
without repeated controlled benchmark runs.

## 9. Authoritative Database Validation

One alert.created event deliberately contains
an outdated target price of 100.00.

The corresponding PostgreSQL record contains
the correct target price of 250.000000.

The matching engine uses the database value.

No incorrect triggers occur while neutral
price updates of 200.00 are processed.

## 10. Duplicate Protection

After all twenty alerts have been triggered,
their original creation events are replayed.

Additional matching price events are published.

All twenty Redis trigger tombstones are preserved.

No additional trigger events are published.

## 11. Cumulative Test Coverage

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
| Concurrent Alert Creation | 8/8 | 8/8 |
| Total | 87/87 | 87/87 |

The totals represent cumulative verification
across thirteen test suites on each version.

An additional configuration protection check
was verified separately.

## 12. Reproduction

Run from the matching-engine directory.

Ensure that the isolated Redis and PostgreSQL
benchmark containers are running.

Configure DB_PASSWORD using a local
environment variable.

For Redis 7, set CONCURRENT_TEST_REDIS_URL to:

    redis://127.0.0.1:6382/2

For Redis 8, set CONCURRENT_TEST_REDIS_URL to:

    redis://127.0.0.1:6380/2

Execute:

    node benchmarks/concurrentAlertTest.js

## 13. Modified Files

- benchmarks/concurrentAlertTest.js
- benchmarks/CONCURRENT_ALERT_RESULTS.md

No matching engine source changes were
required for this test stage.

## 14. Limitations

- Alert creation was simulated through direct
  PostgreSQL insertion and Redis publishing.

- The actual Laravel API and Transactional
  Outbox were not exercised.

- Matching prices were published after
  confirmation of successful alert indexing.

- Cross-stream ordering when a qualifying price
  arrives before alert indexing remains untested.

- The test used twenty alerts and a relatively
  low background price update rate.

- Sustained performance at 5,000 updates per
  second requires separate verification.

- PostgreSQL notification persistence was not
  tested because the Notification Service
  was not connected.

## 15. Conclusion

Concurrent alert creation was successfully
verified on Redis 7 and Redis 8.

All twenty newly created alerts were indexed
and triggered correctly on both versions.

No premature, missing or duplicate trigger
events were observed.

Both alert and price consumer groups completed
processing without pending messages or stream lag.

The results support proceeding to final
performance verification and service integration.

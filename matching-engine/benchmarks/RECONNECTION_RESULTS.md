# Redis Disconnection and Reconnection Test

## Objective

Verify that the Matching Engine survives a temporary Redis
disconnection, reconnects automatically, and resumes event
processing without restarting or publishing duplicate triggers.

## Test Environment

- Test Date: December 16, 2026
- Operating System: Windows
- Node.js: v24.15.0
- Redis: 7 Alpine
- Redis Port: 6383
- Redis Persistence: AOF enabled
- Append Fsync: Always
- PostgreSQL Warm-up: Disabled
- Redis Reconciliation: Disabled
- Matching Engine Instances: 1

## Regression Testing

| Test Suite | Passed | Failed |
|---|---:|---:|
| Unit Tests | 9 | 0 |
| Recovery Test | 5 | 0 |
| Batch Processing Test | 5 | 0 |
| Fast Batch Test | 5 | 0 |
| Reliability Test | 6 | 0 |
| Total | 30 | 0 |

## Test Procedure

1. Started an isolated Redis container.
2. Started the Matching Engine.
3. Published an alert before Redis disconnection.
4. Verified alert indexing and unmatched price processing.
5. Stopped the Redis container while the engine was running.
6. Observed automatic reconnection attempts.
7. Restarted the Redis container.
8. Verified that the engine retained its original process ID.
9. Verified recovery of both stream consumers.
10. Confirmed that the existing alert was preserved.
11. Published a new alert after reconnection.
12. Published matching price events.
13. Repeated matching prices to verify duplicate protection.
14. Verified consumer group pending messages and lag.

## Process Verification

| Metric | Before | After |
|---|---|---|
| Process ID | 38512 | 38512 |
| Start Time | 03:32:42 AM | 03:32:42 AM |
| Process Status | Running | Running |

The Matching Engine was not restarted during the Redis
disconnection and reconnection scenario.

## Functional Results

| Metric | Result |
|---|---:|
| Processed Alert Events | 2 |
| Processed Price Events | 7 |
| Published Trigger Events | 2 |
| Duplicate Trigger Events | 0 |
| Alert Consumer Pending | 0 |
| Price Consumer Pending | 0 |
| Alert Consumer Lag | 0 |
| Price Consumer Lag | 0 |

## Triggered Alerts

| Alert ID | Symbol | Target Price | Current Price |
|---|---|---:|---:|
| 994001 | RECONNECTA | 190.00 | 195.00 |
| 994002 | RECONNECTB | 190.00 | 195.00 |

Both alerts were triggered exactly once, despite repeated
matching price events.

## Redis Stream Contract

- Stream: reconnect.notifications.events
- Production Default Stream: notifications.events
- Redis Field: event
- Event Type: alert.triggered
- Event Format: JSON

## Conclusion

The Matching Engine successfully survived the temporary
Redis interruption and automatically recovered its
connections and stream consumers.

Both alert and price processing resumed without restarting
the engine.

No duplicate trigger events or remaining pending messages
were observed.

## Limitations

- The test used one Matching Engine instance.
- Redis persistence was enabled.
- The test did not simulate complete Redis data loss.
- No pending messages existed at the point of disconnection.
- Mid-processing disconnection requires additional testing.
- Laravel and Notification Service were not included.
- Complete end-to-end notification latency was not measured.

Overall Result: PASSED

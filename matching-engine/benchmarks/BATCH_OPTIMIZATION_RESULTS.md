# Matching Engine Batch Optimization Results

## 1. Overview

The matching engine was enhanced to reduce
Redis command overhead and improve stream
processing efficiency while maintaining
the existing reliability mechanisms.

## 2. Implemented Optimizations

- Combined Lua-based matching queries.
- Atomic retrieval of matching alert details.
- Increased live stream batch size.
- Batch message acknowledgement.
- Removal of individual acknowledgement logs.
- Sequential price event processing.
- Preservation of pending message recovery.
- Preservation of duplicate trigger protection.

## 3. Configuration

| Parameter | Before | After |
|---|---:|---:|
| Live Batch Size | 10 | 250 |
| Recovery Batch Size | 10 | 10 |
| Matching Commands | 2-3 | 1 |
| Acknowledgement | Individual | Batch |
| Retry Delay | 1000 ms | 1000 ms |
| Minimum Idle Time | 0 ms | 0 ms |

## 4. Test Environment

- Operating System: Windows
- Node.js: v24.15.0
- Redis: Docker
- Benchmark Redis Port: 6380
- Active Benchmark Alerts: 100000
- Benchmark Iterations: 30
- Warm-up Iterations: 5

## 5. Direct Performance Results

| Metric | Before | After |
|---|---:|---:|
| Average Latency (ms) | 0.56 | 0.55 |
| Minimum Latency (ms) | 0.45 | 0.47 |
| Maximum Latency (ms) | 0.72 | 0.69 |
| P50 Latency (ms) | 0.53 | 0.53 |
| P95 Latency (ms) | 0.71 | 0.67 |
| P99 Latency (ms) | 0.72 | 0.69 |
| Throughput/sec | 1795.43 | 1810.38 |
| Final RSS (MiB) | 74.91 | 74.88 |
| Remaining Alerts | 100000 | 100000 |
| Triggered Events | 0 | 0 |

The observed direct matching throughput
increased by approximately 0.83%.

The direct benchmark does not measure
stream acknowledgement performance.

## 6. Batch Processing Test Results

| Test Case | Result |
|---|---|
| Successful Batch Processing | PASS |
| Partial Batch Failure | PASS |
| Pending Message Preservation | PASS |
| Recovery Ordering | PASS |
| Duplicate Trigger Protection | PASS |

## 7. Batch Failure and Recovery Results

| Metric | Result |
|---|---:|
| Complete Batch Size | 250 |
| Failure Test Batch Size | 5 |
| Processed Before Failure | 2 |
| Pending After Failure | 3 |
| Recovered Messages | 3 |
| Remaining Pending Messages | 0 |
| Published Trigger Events | 2 |
| Duplicate Trigger Events | 0 |

A processing failure was intentionally introduced
at the third message of a five-message batch.

Only the two successfully processed messages
were acknowledged.

The remaining three messages were recovered
and processed in their original order.

No duplicate trigger events were published.

## 8. Regression Test Summary

| Test Suite | Passed | Failed |
|---|---:|---:|
| Unit Testing | 9 | 0 |
| Functional Testing | 7 | 0 |
| Reliability Testing | 6 | 0 |
| Recovery Testing | 5 | 0 |
| Warm-up Testing | 5 | 0 |
| Batch Processing Testing | 5 | 0 |
| Total | 37 | 0 |

## 9. Limitations

- Direct performance testing used 30 iterations.
- The direct benchmark used unmatched prices.
- CPU measurements are unreliable because of
  the short benchmark duration.
- Sustained stream throughput remains unverified.
- Batch acknowledgement performance requires
  a dedicated load benchmark.
- Price matching remains sequential.
- Only one active consumer per group is supported.
- Large-scale simultaneous alert triggering
  requires additional performance testing.
- End-to-end notification latency remains unverified.
- PostgreSQL integration remains pending.

## 10. Conclusion

All 37 test checks passed successfully.

The combined Lua query and batch acknowledgement
mechanisms preserved the tested functionality,
recovery behaviour and duplicate protection.

Further optimization and sustained stream load
testing are required to verify the project target
of 5000 price updates per second.

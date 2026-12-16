# Sustained Load and Trigger Latency Benchmark

## 1. Objective

Evaluate the matching engine under a sustained,
multi-symbol workload and verify processing throughput,
trigger correctness, duplicate protection, and latency.

## 2. Test Environment

- Test Date: December 13, 2026
- Operating System: Windows
- Node.js: v24.15.0
- Redis: Docker
- Benchmark Redis Port: 6380
- Engine Commit: c583064
- Consumer Batch Size: 250
- Maximum Fast Query Size: 64

## 3. Benchmark Configuration

| Parameter | Value |
|---|---:|
| Stock Symbols | 5000 |
| Initial Active Alerts | 100000 |
| Alerts per Stock | 20 |
| Initial Above Alerts | 50000 |
| Initial Below Alerts | 50000 |
| Target Publishing Rate/sec | 5000 |
| Publishing Duration | 60 seconds |
| Publishing Interval | 50 ms |
| Events per Publishing Batch | 250 |
| Expected Price Events | 300000 |
| Expected Trigger Events | 600 |

The workload included both matching and non-matching
price events across 5000 stock symbols.

Controlled price values were used to provide
deterministic trigger validation.

## 4. Alert Seeding Results

| Metric | Result |
|---|---:|
| Seeded Alerts | 100000 |
| Seeding Time | 2304.10 ms |
| Above Alerts | 50000 |
| Below Alerts | 50000 |

## 5. Sustained Load Results

| Metric | Result |
|---|---:|
| Published Events | 300000 |
| Publishing Time (ms) | 60007.79 |
| Actual Publishing Rate/sec | 4999.35 |
| Processing Rate During Publishing/sec | 4999.35 |
| Acknowledged After Publishing | 300000 |
| Backlog After Publishing | 0 |
| Maximum Sampled Backlog | 0 |
| Drain Time (ms) | 0.00 |
| Overall Processing Rate/sec | 4999.27 |
| Final Acknowledged Events | 300000 |
| Remaining Unread Events | 0 |
| Remaining Pending Events | 0 |
| Completion Rate | 100% |

The matching engine kept pace with the actual
publishing rate throughout the completed benchmark.

The observed processing rate represented
99.987% of the target rate.

No backlog was observed at the sampled
measurement points.

## 6. Trigger Validation

| Metric | Result |
|---|---:|
| Expected Trigger Events | 600 |
| Published Trigger Events | 600 |
| Above Triggers | 300 |
| Below Triggers | 300 |
| Missing Trigger Events | 0 |
| Unexpected Trigger Events | 0 |
| Duplicate Trigger Events | 0 |
| Remaining Active Alerts | 99400 |
| Remaining Above Alerts | 49700 |
| Remaining Below Alerts | 49700 |

All expected triggers were published correctly.

No missing, unexpected, or duplicate trigger
events were detected.

## 7. Redis Price-to-Trigger Latency

Latency was calculated using the difference
between the Redis Stream entry timestamp of
the price event and that of its corresponding
trigger event.

| Metric | Result |
|---|---:|
| Samples | 600 |
| Minimum | 2 ms |
| Average | 5.56 ms |
| P50 | 5 ms |
| P95 | 7 ms |
| P99 | 9 ms |
| Maximum | 13 ms |
| Triggers Below 1000 ms | 600/600 |
| Latency Compliance | 100% |

All measured trigger events satisfied the
one-second latency threshold.

The maximum observed latency was 13 ms.

## 8. Performance Evolution

| Implementation | Throughput/sec |
|---|---:|
| Original Hash Full Scan | 5.66 |
| Initial Sorted Sets | 1543.23 |
| Combined Lua Queries | 1810.38 |
| Stream Processing Before Fast Batch | 1898.59 |
| Fast Batch High-Load Test | 4993.12 |
| Sustained Multi-Symbol Test | 4999.35 |

Direct matching benchmarks and stream-processing
benchmarks represent different test configurations
and should not be treated as strictly equivalent.

## 9. Validation Status

| Validation | Status |
|---|---|
| Multi-Symbol Processing | PASS |
| Sustained Workload Processing | PASS |
| Message Completion | PASS |
| Above Alert Matching | PASS |
| Below Alert Matching | PASS |
| Trigger Correctness | PASS |
| Duplicate Protection | PASS |
| Pending Message Clearance | PASS |
| Redis Price-to-Trigger Latency | PASS |

## 10. Reproduction

Run the following commands from matching-engine:

    docker exec stock-benchmark-redis redis-cli PING
    node --check benchmarks/sustainedLoadBenchmark.js
    node benchmarks/sustainedLoadBenchmark.js

## 11. Limitations

- Results are based on one completed 60-second run.
- An earlier run returned to the terminal after
  230000 events without a final validation report.
  That run was excluded from the final results.
- Prices were generated using a deterministic workload.
- The benchmark used 100000 initial active alerts.
- Only 600 of the 300000 price events triggered alerts.
- Higher trigger densities require further testing.
- Backlog measurements were sampled periodically.
- The measured throughput was slightly below the
  exact target of 5000 updates per second.
- Redis Stream timestamps have millisecond resolution.
- Latency excludes Laravel, PostgreSQL notification
  persistence, and final notification delivery.
- Concurrent alert creation was not tested.
- PostgreSQL startup integration remains pending.

## 12. Conclusion

The matching engine successfully processed
300000 price events across 5000 stock symbols
with 100000 initial active alerts.

The observed sustained processing rate was
4999.35 updates per second.

All 600 expected alerts were triggered correctly,
with zero missing or duplicate trigger events.

The average Redis price-to-trigger latency was
5.56 ms, while the maximum latency was 13 ms.

The results demonstrate that the optimized matching
engine can handle approximately 5000 price updates
per second under the tested workload.

Full system performance and end-to-end notification
latency require integration with Laravel, PostgreSQL,
and the Notification Service.

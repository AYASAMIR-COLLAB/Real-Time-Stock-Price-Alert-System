# Optimized Matching Engine Performance Results

## 1. Overview

The matching engine was optimized by replacing
the full-scan Redis Hash approach with Redis
Sorted Sets and score-based range queries.

Redis Hash is retained for storing complete alert
metadata, while Sorted Sets provide efficient
price-based indexing.

## 2. Test Environment

- Operating System: Windows
- Node.js Version: v24.15.0
- Redis: Docker Container
- Benchmark Redis Port: 6380
- Active Alerts: 100,000
- Stock Symbol: BENCH
- Target Price: 250.00
- Current Price: 190.00
- Alert Direction: Above
- Warm-up Iterations: 5
- Measured Iterations: 30

## 3. Functional Testing

| Test Case | Result |
|---|---|
| Sorted Set Storage | PASS |
| Duplicate Alert Storage | PASS |
| No Matching Alerts | PASS |
| Above Matching | PASS |
| Below Matching | PASS |
| Duplicate Price Updates | PASS |
| Trigger Event Validation | PASS |

All 9 unit tests and 7 functional tests passed.

## 4. Direct Matching Benchmark

| Metric | Baseline | Optimized |
|---|---:|---:|
| Active Alerts | 100000 | 100000 |
| Seed Time (ms) | 343.89 | 640.75 |
| Test Iterations | 30 | 30 |
| Execution Time (ms) | 5297.64 | 19.44 |
| Average Latency (ms) | 176.58 | 0.65 |
| Minimum Latency (ms) | 156.08 | 0.46 |
| Maximum Latency (ms) | 222.84 | 1.48 |
| P50 Latency (ms) | 171.30 | 0.56 |
| P95 Latency (ms) | 221.41 | 0.98 |
| P99 Latency (ms) | 222.84 | 1.48 |
| Throughput (updates/sec) | 5.66 | 1543.23 |
| Node.js CPU Usage (%) | 97.33 | 0.00 |
| Initial RSS (MiB) | 215.25 | 74.94 |
| Final RSS (MiB) | 233.75 | 74.96 |
| Remaining Alerts | 100000 | 100000 |

## 5. Redis Stream Load Benchmark

| Metric | Baseline | Optimized |
|---|---:|---:|
| Target Publishing Rate | 2000 | 2000 |
| Published Events | 4000 | 4000 |
| Publishing Time (ms) | 2011.18 | 2002.55 |
| Actual Publishing Rate | 1988.89 | 1997.45 |
| Initial Unread Events | 3989 | 2389 |
| Initial Pending Events | 3 | 1 |
| Initial Backlog | 3992 | 2390 |
| Initial Acknowledged Events | 8 | 1610 |
| Observation Period (sec) | 10 | 10 |
| Final Unread Events | 3929 | 0 |
| Final Pending Events | 6 | 0 |
| Final Backlog | 3935 | 0 |
| Final Acknowledged Events | 65 | 4000 |
| Observation Throughput | 5.69 | 238.70 |
| Completion Rate (%) | 1.625 | 100 |

## 6. Redis Memory Usage

| Storage Component | Bytes |
|---|---:|
| Baseline Hash | 13739636 |
| Optimized Hash | 13739641 |
| Optimized Sorted Set | 1942165 |
| Optimized Total | 15681806 |

The optimized storage structure requires
approximately 14.14% more Redis memory.

## 7. Performance Improvements

| Metric | Improvement |
|---|---:|
| Average Latency Reduction | 99.63% |
| Direct Throughput Speedup | 272.66x |
| Final Node.js RSS Reduction | 67.93% |
| Final Stream Backlog Reduction | 100% |
| Completed Events Ratio | 61.54x |
| Additional Redis Storage | 14.14% |

## 8. Algorithmic Complexity

### Baseline

- Data Structure: Redis Hash
- Search Method: Full Scan
- Search Complexity: O(N)

### Optimized

- Data Structure: Redis Sorted Sets + Hash
- Search Method: Score-based Range Query
- Range Query Complexity: O(log N + M)

N represents the total number of indexed alerts.
M represents the number of matching alerts.

## 9. Findings

The optimized implementation significantly
reduces matching latency by retrieving only
alerts that satisfy the current price conditions.

Average latency decreased from 176.58 ms to
0.65 ms, while direct matching throughput
increased from 5.66 to 1543.23 updates per second.

Under the same stream load test configuration,
the optimized engine acknowledged all 4000
published events within the observation window,
while the baseline acknowledged only 65 events.

The additional Redis memory requirement is
approximately 14.14%, representing a trade-off
between storage overhead and search efficiency.

## 10. Limitations

- Performance testing used a single stock symbol.
- All benchmark alerts remained unmatched.
- Direct matching latency excludes stream queueing
  and notification delivery.
- The optimized CPU measurement is unreliable
  because the test execution time was very short.
- Observation throughput includes potential idle
  time after the stream backlog was cleared.
- RSS measurements represent initial and final
  memory, rather than peak memory consumption.
- Redis key memory measurements are estimates.
- P99 estimates are based on 30 measured iterations.
- Sustained processing of 5000 updates per second
  has not yet been demonstrated.
- End-to-end notification latency and failure
  recovery require further testing.

## 11. Reproducibility

The original baseline implementation and benchmark
scripts are preserved in Git commit dfa907f.

The optimized implementation is benchmarked using
the updated matching engine and the same alert
dataset characteristics.

## 12. Conclusion

Redis Sorted Sets provide a substantial improvement
over full-scan Redis Hash matching for the tested
workload, with considerably lower matching latency,
higher throughput, and reduced stream backlog.

Further work is required to implement reliable
failure recovery, atomic trigger handling,
database warm-up, and sustained high-load testing.

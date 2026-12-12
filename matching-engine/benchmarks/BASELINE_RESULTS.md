# Baseline Performance Benchmark

## Test Environment

- Operating System: Windows
- Node.js Version: v24.15.0
- Redis: Docker Container
- Benchmark Redis Port: 6380
- Data Structure: Redis Hash
- Matching Algorithm: Full Scan
- Active Alerts: 100,000
- Stock Symbol: BENCH
- Alert Direction: Above
- Target Price: 250.00
- Current Price: 190.00

## Dataset Preparation

| Metric | Result |
|---|---:|
| Total Alerts | 100,000 |
| Insertion Time | 343.89 ms |
| Redis Hash Memory | 13,739,636 bytes |

## Direct Matching Benchmark

| Metric | Result |
|---|---:|
| Warm-up Iterations | 5 |
| Test Iterations | 30 |
| Total Execution Time | 5297.64 ms |
| Average Latency | 176.58 ms |
| Minimum Latency | 156.08 ms |
| Maximum Latency | 222.84 ms |
| P50 Latency | 171.30 ms |
| P95 Latency | 221.41 ms |
| P99 Latency | 222.84 ms |
| Throughput | 5.66 updates/sec |
| Total Comparisons | 3,000,000 |
| Comparisons/sec | 566289.50 |
| Node.js CPU Usage | 97.33% |
| Initial RSS Memory | 215.25 MiB |
| Final RSS Memory | 233.75 MiB |
| Remaining Alerts | 100,000 |

## Redis Stream Load Benchmark

| Metric | Result |
|---|---:|
| Target Publishing Rate | 2000 updates/sec |
| Publishing Duration | 2 seconds |
| Published Events | 4000 |
| Publishing Time | 2011.18 ms |
| Actual Publishing Rate | 1988.89 updates/sec |
| Initial Unread Events | 3989 |
| Initial Pending Events | 3 |
| Initial Backlog | 3992 |
| Initial Acknowledged Events | 8 |
| Observation Period | 10 seconds |
| Final Unread Events | 3929 |
| Final Pending Events | 6 |
| Final Backlog | 3935 |
| Final Acknowledged Events | 65 |
| Processing Throughput | 5.69 updates/sec |
| Remaining Alerts | 100,000 |

## Findings

The baseline implementation uses Redis Hash and
performs a full scan of all active alerts for each
incoming price update.

The direct matching benchmark achieved an average
latency of 176.58 ms and a throughput of 5.66
price updates per second.

Under stream-based load testing, the publisher
achieved 1988.89 updates per second, while the
matching engine processed only 5.69 updates
per second during the observation period.

At the final observation point, 98.375% of the
published events remained unprocessed.

These results demonstrate a significant processing
bottleneck in the full-scan matching implementation.

## Limitations

- Testing was conducted on a single stock symbol.
- All alerts remained unmatched during the benchmark.
- Direct matching latency excludes stream queueing
  and notification delivery.
- CPU usage represents the Node.js process.
- RSS measurements are not peak memory measurements.
- The benchmark used 30 measured iterations.

## Proposed Optimization

Replace full-scan matching with Redis Sorted Sets
and score-based range queries to retrieve only
alerts satisfying the current price conditions.#

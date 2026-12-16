# Scalable Price Simulator Benchmark Results

## 1. Overview

The price simulator was enhanced to support
5,000 stock symbols and configurable publishing
rates using batched Redis Stream operations.

## 2. Implementation

- Dynamic stock universe.
- Support for 5,000 stock symbols.
- Random walk price generation.
- Round-robin stock selection.
- Batched event publishing.
- Configurable publishing rates.
- Configurable batch intervals.
- Configurable execution duration.
- Aggregated throughput monitoring.
- Event contract version 1 compatibility.

## 3. Test Environment

- Operating System: Windows
- Node.js: v24.15.0
- Redis: Docker
- Benchmark Redis Port: 6380
- Stock Count: 5000
- Batch Interval: 50 ms
- Target Test Duration: 5 seconds

## 4. Benchmark Results

| Metric | Test 1 | Test 2 |
|---|---:|---:|
| Target Rate/sec | 2000 | 5000 |
| Batch Size | 100 | 250 |
| Expected Events | 10000 | 25000 |
| Published Events | 10000 | 25000 |
| Redis Stream Length | 10000 | 25000 |
| Execution Time (ms) | 5000.02 | 5012.87 |
| Actual Rate/sec | 1999.99 | 4987.16 |
| Target Achievement | 100.00% | 99.74% |
| Event Count Shortfall | 0 | 0 |

## 5. Observed Publishing Rates

| Reporting Interval | Test 1 | Test 2 |
|---|---:|---:|
| 1 | 1989.23 | 4937.35 |
| 2 | 1994.56 | 5014.32 |
| 3 | 2008.68 | 4990.48 |
| 4 | 2004.99 | 5016.72 |

## 6. Event Contract

The sampled price.updated event contained:

- UUID event identifier.
- Event type.
- UTC ISO 8601 timestamp.
- Event version.
- Stock symbol.
- Decimal price string.

The existing event contract was preserved.

## 7. Limitations

- Each benchmark targeted a five-second duration.
- Sustained publishing requires longer testing.
- The average rate of the second test was slightly
  below the exact target of 5000 updates/sec.
- Matching engine processing was not included.
- End-to-end notification latency was not measured.
- Redis server failure recovery was not tested.
- Partial batch failures require additional handling.
- Stream retention policies require team coordination.

## 8. Conclusion

The scalable simulator successfully published
35,000 events across two independent benchmarks.

Redis Stream lengths matched the expected event
counts in both tests.

The maximum observed average publishing rate was
4987.16 updates/sec, representing 99.74% of the
5000 updates/sec target.

Further development will focus on matching engine
throughput and end-to-end processing latency.

## 9. Full Event Validation Results

All 25,000 published events from the second
benchmark were validated automatically.

| Validation Metric | Result |
|---|---:|
| Total Events | 25000 |
| Unique Event IDs | 25000 |
| Unique Stock Symbols | 5000 |
| Updates per Stock | 5 |
| Duplicate Event IDs | 0 |
| Invalid Events | 0 |
| Validation Success Rate | 100% |

The validation confirmed UUID uniqueness,
event type, event version, timestamp format,
stock symbol format, positive decimal prices,
and equal update distribution across all stocks.

Validation Script:
benchmarks/validatePublishedEvents.js

Final Validation Status: PASS

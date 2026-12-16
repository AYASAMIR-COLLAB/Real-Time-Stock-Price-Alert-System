# Matching Engine

## Overview

The Matching Engine is a Node.js service responsible for
processing stock price updates and matching them against
active user alerts using Redis Streams and Sorted Sets.

## Features

- Redis Streams and Consumer Groups.
- Optimized matching using Redis Sorted Sets.
- Atomic alert triggering using Lua scripts.
- Batch processing and acknowledgements.
- Duplicate trigger protection.
- Pending message recovery.
- Automatic Redis reconnection.
- PostgreSQL startup warm-up.
- Historical alert validation.
- Optional Redis index reconciliation.
- Redis 7 and Redis 8 compatibility.
- Docker support.

## Architecture

Laravel API
    -> alerts.events
    -> Matching Engine

Price Simulator
    -> prices.events
    -> Matching Engine

Matching Engine
    -> notifications.events
    -> Notification Service
    -> Laravel Internal Notification API

## Redis Stream Configuration

| Stream | Event Type | Redis Field |
|---|---|---|
| alerts.events | alert.created | event |
| prices.events | price.updated | event |
| notifications.events | alert.triggered | event |

Events are stored as JSON strings inside the Redis
field named `event`.

The Matching Engine also supports the legacy `payload`
field for incoming events.

## Notification Event Contract

The Matching Engine publishes the following event structure:

```json
{
    "event_id": "ac842259-5af5-4855-9a91-cf40d86a4924",
    "event_type": "alert.triggered",
    "occurred_at": "2026-12-16T01:41:38.039Z",
    "version": 1,
    "data": {
        "alert_id": 994001,
        "user_id": 1,
        "symbol": "RECONNECTA",
        "target_price": "190.00",
        "current_price": "195.00",
        "direction": "above"
    }
}
```

All fields required by the Laravel internal notification
endpoint are included.

The Notification Service must convert the nested event
into the following flat HTTP request payload:

```json
{
    "event_id": "ac842259-5af5-4855-9a91-cf40d86a4924",
    "alert_id": 994001,
    "user_id": 1,
    "symbol": "RECONNECTA",
    "target_price": "190.00",
    "current_price": "195.00",
    "direction": "above"
}
```

The Redis event envelope should remain unchanged.

## Environment Variables

| Variable | Example Value |
|---|---|
| REDIS_URL | redis://redis:6379 |
| ALERT_STREAM | alerts.events |
| PRICE_STREAM | prices.events |
| NOTIFICATION_STREAM | notifications.events |
| ALERT_GROUP | matching-alerts-group |
| ALERT_CONSUMER | matching-consumer-1 |
| PRICE_GROUP | matching-prices-group |
| PRICE_CONSUMER | price-consumer-1 |
| POSTGRES_WARMUP_ENABLED | true |
| REDIS_RECONCILIATION_ENABLED | false |
| DB_HOST | postgres |
| DB_PORT | 5432 |
| DB_DATABASE | stock_alerts |
| DB_USERNAME | stock_user |
| DB_PASSWORD | Set through environment |

Actual credentials must not be committed to Git.

## Installation

Install dependencies:

```bash
npm ci
```

Configure environment variables using `.env.example`
as a reference.

Start the Matching Engine:

```bash
npm start
```

Run unit tests:

```bash
npm test
```

## PostgreSQL Warm-up

When `POSTGRES_WARMUP_ENABLED=true`, the Matching
Engine loads active alerts from PostgreSQL during startup.

Historical alert events are validated against the current
database state before indexing.

Database migrations must be completed before starting
the Matching Engine with warm-up enabled.

## Redis Index Reconciliation

When `REDIS_RECONCILIATION_ENABLED=true`, the Matching
Engine removes derived alert indexes and rebuilds them
from active PostgreSQL records.

Triggered alert markers and unrelated Redis keys are
preserved.

Reconciliation requires PostgreSQL warm-up to be enabled.

The recommended initial integration configuration is:

```env
POSTGRES_WARMUP_ENABLED=true
REDIS_RECONCILIATION_ENABLED=false
```

## Single-instance Safety

The current Matching Engine implementation supports
one active instance only.

Running multiple instances concurrently is not supported,
including when reconciliation is disabled.

Pending message recovery uses immediate claiming,
which assumes one active consumer per consumer group.

Index reconciliation must not run while another Matching
Engine instance is accessing the same alert indexes.

Redis index rebuilding is not atomic across the complete
dataset.

Distributed locking, coordinated reconciliation and
horizontal scaling are not implemented.

## Redis Reconnection and Recovery

The Matching Engine handles temporary Redis connection
failures without terminating its consumer loops.

After reconnection, pending message recovery is performed
before normal stream consumption resumes.

The recovery implementation was tested by stopping and
restarting an isolated Redis container while the Matching
Engine remained running.

The same Node.js process continued running throughout
the test.

### Reconnection Test Results

| Metric | Result |
|---|---:|
| Process ID Before | 38512 |
| Process ID After | 38512 |
| Engine Restarts | 0 |
| Processed Alert Events | 2 |
| Processed Price Events | 7 |
| Published Trigger Events | 2 |
| Duplicate Trigger Events | 0 |
| Remaining Pending Messages | 0 |
| Consumer Lag | 0 |

Regression testing after the reconnection changes:

| Test Suite | Passed |
|---|---:|
| Unit Tests | 9/9 |
| Recovery Test | 5/5 |
| Batch Processing Test | 5/5 |
| Fast Batch Test | 5/5 |
| Reliability Test | 6/6 |
| Total | 30/30 |

See [Reconnection Results](benchmarks/RECONNECTION_RESULTS.md)
for the complete test report.

## Performance Benchmark

The following results were recorded during the sustained
Redis 7 performance benchmark before the reconnection
handling changes.

| Metric | Result |
|---|---:|
| Stock Symbols | 5,000 |
| Active Alerts | 100,000 |
| Benchmark Duration | 60 seconds |
| Processed Price Updates | 300,000 |
| Processing Throughput | 4,999.14 updates/sec |
| Expected Trigger Events | 600 |
| Actual Trigger Events | 600 |
| Missing Trigger Events | 0 |
| Duplicate Trigger Events | 0 |
| Mean Trigger Latency | 6.97 ms |
| P50 Trigger Latency | 7 ms |
| P95 Trigger Latency | 9 ms |
| P99 Trigger Latency | 15 ms |
| Maximum Trigger Latency | 18 ms |

### Benchmark Scope

The reported latency represents price-to-trigger latency.

It measures the interval between the price event and
the publication of the corresponding alert.triggered event
to Redis.

It does not include:

- Notification Service processing.
- HTTP requests to the Laravel internal endpoint.
- PostgreSQL notification persistence.
- WebSocket or final user notification delivery.

Complete end-to-end notification latency requires
integrated testing with the remaining services.

The benchmark used one Matching Engine instance,
100,000 active alerts and a controlled workload.

It does not establish capacity for five million
simultaneous users.

See [Final Performance Results](benchmarks/FINAL_PERFORMANCE_RESULTS.md)
for detailed benchmark results.

## Docker Support

Build the Matching Engine image from this directory:

```bash
docker build -t stock-matching-engine:local .
```

The service is designed to use the shared Redis and
PostgreSQL services in the unified Docker Compose setup.

Database migrations must complete before PostgreSQL
warm-up begins.

The Price Simulator should start after the Matching
Engine has initialized its consumer groups and completed
startup recovery.

Only one Matching Engine instance should be started.

## Integration Status

- Laravel Outbox event format compatibility: confirmed
  at the code-contract level.
- Nested notification event structure: implemented.
- Legacy incoming payload compatibility: tested.
- PostgreSQL warm-up: independently tested.
- Docker image: built and smoke-tested before the
  reconnection changes.
- Unified Docker Compose integration: pending team testing.
- Complete end-to-end notification delivery: pending.

## Limitations

- One active Matching Engine instance is supported.
- Complete Redis data loss is not automatically recovered.
- Missing consumer groups require explicit intervention.
- Permanently invalid events may block ordered processing.
- Redis reconnection was tested with persistence enabled.
- Disconnection during in-flight message processing
  requires additional testing.
- End-to-end notification latency has not been measured.

## Test Reports

- [Baseline Results](benchmarks/BASELINE_RESULTS.md)
- [Optimized Results](benchmarks/OPTIMIZED_RESULTS.md)
- [Reliability Results](benchmarks/RELIABILITY_RESULTS.md)
- [Recovery Results](benchmarks/RECOVERY_RESULTS.md)
- [Warm-up Results](benchmarks/WARMUP_RESULTS.md)
- [Batch Optimization Results](benchmarks/BATCH_OPTIMIZATION_RESULTS.md)
- [High Load Results](benchmarks/HIGH_LOAD_RESULTS.md)
- [Sustained Load Results](benchmarks/SUSTAINED_LOAD_RESULTS.md)
- [Historical Replay Results](benchmarks/HISTORICAL_REPLAY_RESULTS.md)
- [Reconciliation Results](benchmarks/RECONCILIATION_RESULTS.md)
- [Redis Compatibility Results](benchmarks/REDIS_COMPATIBILITY_RESULTS.md)
- [Concurrent Alert Results](benchmarks/CONCURRENT_ALERT_RESULTS.md)
- [Final Performance Results](benchmarks/FINAL_PERFORMANCE_RESULTS.md)
- [Docker Smoke Results](benchmarks/DOCKER_SMOKE_RESULTS.md)
- [Reconnection Results](benchmarks/RECONNECTION_RESULTS.md)

# Docker Packaging and Smoke Testing

## 1. Objective

Package the Matching Engine and Price Simulator
as independent Docker images and verify their
operation within a shared container network.

The smoke test validates container startup,
Redis connectivity, PostgreSQL connectivity,
automatic warm-up, price publishing, alert
matching and event consistency.

## 2. Test Environment

- Test Date: December 13, 2026
- Host Operating System: Windows
- Container Platform: Docker Desktop Linux
- Node.js Base Image: node:24-bookworm-slim
- Container Node.js Version: v24.24.0
- Redis Version: 7.4.12
- PostgreSQL Version: 16
- Base Commit: 9896fdb

## 3. Docker Implementation

Both services use:

- Independent Dockerfiles.
- Debian Slim Node.js base images.
- Reproducible dependency installation with npm ci.
- Production dependencies only.
- Non-root execution using the node user.
- Direct Node.js process execution.
- Environment-based runtime configuration.
- Docker ignore rules excluding local secrets,
  development dependencies and benchmark files.

Neither service requires a published HTTP port
because both operate as background workers.

## 4. Docker Build Results

| Metric | Matching Engine | Price Simulator |
|---|---:|---:|
| Build Status | PASS | PASS |
| Build Time | 34.2 s | 3.1 s |
| Image Size | 237 MB | 236 MB |
| Node.js Version | 24.24.0 | 24.24.0 |
| Runtime User | node | node |
| Image ID | f61b77368e47 | 9e0791bbfe14 |

The second image build reused the downloaded
Node.js base image.

## 5. Docker Network

Network name:

    stock-node-smoke

Connected services:

- stock-redis7-test
- stock-benchmark-postgres
- stock-matching-smoke
- stock-simulator-smoke

The containers communicate using Docker DNS
and internal service ports.

Redis endpoint:

    redis://stock-redis7-test:6379/4

PostgreSQL endpoint:

    stock-benchmark-postgres:5432

Database:

    stock_alerts_test

Redis logical database 4 was empty before
the smoke test.

## 6. PostgreSQL Test Data

Isolated schema:

    docker_smoke_3cabe3e03e484d9c8657d833ed5a3db5

| Alert ID | Symbol | Direction | Target Price |
|---:|---|---|---:|
| 993001 | AAPL | above | 0.010000 |
| 993002 | TSLA | below | 1000000.000000 |

The thresholds were intentionally selected
to produce deterministic matching outcomes
within the expected simulator price range.

## 7. Matching Engine Startup

| Metric | Result |
|---|---:|
| Redis Connection | PASS |
| PostgreSQL Connection | PASS |
| PostgreSQL Warm-up | Enabled |
| Startup Reconciliation | Disabled |
| Total Alerts | 2 |
| Stored Alerts | 2 |
| Skipped Alerts | 0 |
| Warm-up Time | 9.76 ms |
| Initial Alert Catch-up | PASS |
| Alert Consumer Readiness | PASS |
| Price Consumer Readiness | PASS |

The simulator was started after both matching
engine consumers were ready.

## 8. Price Simulator Configuration

| Parameter | Value |
|---|---:|
| Stock Count | 5 |
| Target Rate | 100/sec |
| Batch Interval | 50 ms |
| Duration | 3 seconds |
| Expected Price Events | 300 |

## 9. Price Simulator Results

| Metric | Actual Result |
|---|---:|
| Published Updates | 300 |
| Execution Time | 2999.24 ms |
| Actual Publishing Rate | 100.03/sec |
| Exit Code | 0 |

The simulator completed its configured
execution duration and exited normally.

## 10. Alert Matching Results

| Alert ID | Symbol | Target Price | Trigger Price | Result |
|---:|---|---:|---:|---|
| 993001 | AAPL | 0.010000 | 189.50 | PASS |
| 993002 | TSLA | 1000000.000000 | 250.34 | PASS |

Both expected trigger events were published
successfully using the official event field.

## 11. Redis Stream Verification

| Metric | Expected | Actual |
|---|---:|---:|
| Published Price Events | 300 | 300 |
| Published Trigger Events | 2 | 2 |
| Consumer Count | 1 | 1 |
| Entries Read | 300 | 300 |
| Pending Events | 0 | 0 |
| Consumer Group Lag | 0 | 0 |
| AAPL Trigger Tombstone | 1 | 1 |
| TSLA Trigger Tombstone | 1 | 1 |
| AAPL Active Redis Alerts | 0 | 0 |
| TSLA Active Redis Alerts | 0 | 0 |

The Redis CLI results confirm complete
price consumption and correct alert index removal.

## 12. Event Contract Verification

A captured notification event:

```json
{
    "event_id": "7f13950a-5695-4f78-803b-2fd8a2ce8248",
    "event_type": "alert.triggered",
    "occurred_at": "2026-12-13T04:49:04.538Z",
    "version": 1,
    "data": {
        "alert_id": 993001,
        "user_id": 1,
        "symbol": "AAPL",
        "target_price": "0.010000",
        "current_price": "189.50",
        "direction": "above"
    }
}
```

The event contains the expected envelope
and notification payload.

## 13. Integration Configuration

The shared Docker Compose environment
should provide the following service settings.

Matching Engine:

    REDIS_URL=redis://redis:6379
    ALERT_STREAM=alerts.events
    PRICE_STREAM=prices.events
    NOTIFICATION_STREAM=notifications.events
    ALERT_GROUP=matching-alerts-group
    ALERT_CONSUMER=matching-consumer-1
    PRICE_GROUP=matching-prices-group
    PRICE_CONSUMER=price-consumer-1
    POSTGRES_WARMUP_ENABLED=true
    REDIS_RECONCILIATION_ENABLED=false
    DB_HOST=postgres
    DB_PORT=5432
    DB_DATABASE=stock_alerts
    DB_USERNAME=stock_user

DB_PASSWORD must be supplied through the
shared environment configuration.

Price Simulator:

    REDIS_URL=redis://redis:6379
    PRICE_STREAM=prices.events
    STOCK_COUNT=5000
    UPDATES_PER_SECOND=5000
    BATCH_INTERVAL_MS=50
    RUN_DURATION_SECONDS=0

The shared Compose configuration must
ensure database migrations are completed
before matching engine warm-up begins.

Price publishing should start after matching
engine consumer readiness is confirmed.

## 14. Added Files

- matching-engine/Dockerfile
- matching-engine/.dockerignore
- price-simulator/Dockerfile
- price-simulator/.dockerignore
- matching-engine/benchmarks/DOCKER_SMOKE_RESULTS.md

## 15. Limitations

- The smoke test used five stock symbols
  and 300 price updates.

- Full sustained throughput inside Docker
  was not evaluated in this test.

- The container Node.js version differs
  from the local benchmark Node.js version.

- The base image tag is not pinned to a
  specific patch version or image digest.

- Laravel API and Transactional Outbox
  were not connected in this environment.

- Notification Service and PostgreSQL
  notification persistence were not tested.

- PostgreSQL alert status remains active
  until the downstream notification service
  performs the required transactional update.

- Shared Docker Compose integration,
  service readiness coordination and full
  end-to-end testing remain pending.

## 16. Conclusion

Both Node.js services were successfully
packaged and executed within Docker.

The matching engine connected to Redis and
PostgreSQL, loaded both active alerts and
processed all 300 simulator price updates.

Both expected alerts were triggered correctly.

No pending price events or consumer group
lag remained at the end of the test.

The results support proceeding to the
shared Docker Compose integration and
end-to-end system testing.

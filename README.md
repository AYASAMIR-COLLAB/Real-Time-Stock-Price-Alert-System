# Real-Time Stock Price Alert System

Users create price alerts (for example "AAPL above 190") and get a notification when the market price meets the condition.
Software Engineering Graduation Project.

## Architecture

```text
Client -> Laravel API -> PostgreSQL (alerts + outbox_events)
Outbox Publisher -> Redis Stream: alerts.events -------+
Price Simulator  -> Redis Stream: prices.events -------+-> Matching Engine
Matching Engine  -> Redis Stream: notifications.events -> Notification Service
Notification Service -> Laravel internal API -> PostgreSQL (notifications)
```

| Service | Technology | Role |
|---|---|---|
| `api` | Laravel | Alerts API and internal notification endpoint |
| `migrate` | Laravel | Runs database migrations once, then exits |
| `outbox-publisher` | Laravel | Publishes pending outbox events every second |
| `matching-engine` | Node.js | Matches prices against active alerts |
| `price-simulator` | Node.js | Generates price updates for 5,000 symbols |
| `notification-service` | Node.js | Delivers triggered alerts to Laravel |
| `postgres` | PostgreSQL 16 | Persistent data |
| `redis` | Redis 7 | Streams and alert indexes |

## Running the System

Requirements: Docker Desktop, Node.js 18+ (for the tests), and about 10 GB of free disk space.

```powershell
copy api\.env.example api\.env
docker compose build
docker compose run --rm --no-deps api php artisan key:generate
docker compose up -d
docker compose ps -a
```

All services should be `Up`; `migrate` should show `Exited (0)`.

The API runs on `http://localhost:8000`. The internal service token defaults to `dev-internal-token`; set `INTERNAL_SERVICE_TOKEN` in a root `.env` file to change it.

Stop everything with `docker compose down`.

## Creating an Alert

Create a test user and token:

```powershell
docker compose exec api php artisan tinker --execute="echo App\Models\User::factory()->create()->createToken('demo')->plainTextToken;"
```

Create an alert:

```powershell
$headers = @{ Authorization = "Bearer <TOKEN>"; Accept = "application/json" }
$body = @{ symbol = "AAPL"; target_price = 190; direction = "above" } | ConvertTo-Json
Invoke-RestMethod -Method Post -Uri http://localhost:8000/api/alerts -Headers $headers -Body $body -ContentType "application/json"
```

## Reliability

- **Outbox pattern:** the alert and its event are saved in one database transaction.
- **Acknowledge after success:** the Notification Service ACKs a message only after Laravel accepts it.
- **Retry:** unacknowledged notifications are retried; after 5 failed attempts they move to `notifications.dead`.
- **Idempotency:** processed `event_id`s are kept in Redis for 24 hours, and Laravel allows one notification per alert.

## Testing

Run from the project root while the system is up:

```powershell
node tests/integration-test.js
node tests/latency-test.js
node tests/load-test.js
```

### Integration Test: 11/11 passed (Docker Compose)

- "Above" and "below" alerts are delivered end to end.
- No notification before the target price is reached.
- Exactly one notification per alert; duplicate events are skipped.
- A notification raised while Laravel is down is delivered after it restarts.

### Notification Latency

Measured from publishing a price until the notification is saved and ACKed.
30 samples, one at a time, price simulator stopped (not under load).

| Min | Average | p50 | p95 | Max |
|---:|---:|---:|---:|---:|
| 130 ms | 162 ms | 154 ms | 205 ms | 214 ms |

### Load Test

`node tests/load-test.js` runs the price simulator at 2,000 and 5,000 updates/sec for 60 seconds each while creating 300 alerts per rate, and reports processing rate, consumer lag, delivery time and dead letters.

Results with Docker Desktop on a Windows development machine:

| Metric | 2,000 updates/sec | 5,000 updates/sec |
|---|---:|---:|
| Processed updates/sec | 1,953 | not recorded |
| Final consumer lag | 0 | 0 |
| Delivered within the measurement window | 292/300 | 292/300 |
| Delivery p50 | 2,842 ms | 1,392 ms |
| Delivery p95 | 4,312 ms | 2,341 ms |
| Delivery max | 4,921 ms | 2,717 ms |
| Dead letters | 0 | 0 |

Delivery time is measured from the trigger being published to the notification being saved and ACKed.
The 8 remaining alerts in each run had not triggered when the simulator stopped. They triggered once it ran again, and all 600 alerts ended as `triggered`.

More component-level results are in `matching-engine/benchmarks/` and `price-simulator/benchmarks/`.

## Known Limitations

- Redis Streams have no maximum length, so memory and disk use grow while the simulator runs.
- The Matching Engine runs as a single instance.
- `php artisan serve` is used for development, not production.

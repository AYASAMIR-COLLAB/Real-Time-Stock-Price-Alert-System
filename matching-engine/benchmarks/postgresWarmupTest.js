const assert = require("node:assert/strict");
const { randomUUID } = require("node:crypto");

process.env.REDIS_URL =
    (process.env.BENCHMARK_REDIS_URL || "redis://127.0.0.1:6380");

process.env.DB_HOST = "127.0.0.1";

process.env.DB_PORT = "5433";

process.env.DB_DATABASE =
    "stock_alerts_test";

process.env.DB_USERNAME = "stock_user";

const runId = randomUUID();

process.env.NOTIFICATION_STREAM =
    `benchmark.postgres.notifications.${runId}`;

const { redisClient } = require("../src/redis");

const {
    createPostgresPool,
    checkPostgresConnection
} = require("../src/postgres");

const {
    getActiveAlerts,
    mapAlert
} = require("../src/alertRepository");

const {
    warmUpAlerts
} = require("../src/warmup");

const {
    getKeys
} = require("../src/alertStore");

const { matchPrice } = require("../src/matcher");

const SYMBOL =

    "PG" +

    runId
        .replace(/-/g, "")
        .slice(0, 12)
        .toUpperCase();

let pool;

async function createTestData() {

    // Temporary tables are isolated to this connection.

    await pool.query(`
        CREATE TEMP TABLE users (
            id BIGINT PRIMARY KEY
        );

        CREATE TEMP TABLE alerts (
            id BIGINT PRIMARY KEY,
            user_id BIGINT REFERENCES users(id),
            symbol VARCHAR(20),
            target_price DECIMAL(18,6),
            direction VARCHAR(10),
            status VARCHAR(20) DEFAULT 'active',
            triggered_at TIMESTAMP NULL,
            created_at TIMESTAMP DEFAULT NOW(),
            updated_at TIMESTAMP DEFAULT NOW()
        );

        CREATE INDEX ON alerts (symbol, status);

        INSERT INTO users (id)
        VALUES (1);
    `);

    await pool.query(
        `
        INSERT INTO alerts (
            id,
            user_id,
            symbol,
            target_price,
            direction,
            status
        )
        VALUES
            (960001, 1, $1, 190, 'above', 'active'),
            (960002, 1, $1, 180, 'below', 'active'),
            (960003, 1, $1, 250, 'above', 'active'),
            (960004, 1, $1, 190, 'above', 'triggered')
        `,
        [SYMBOL]
    );

    console.log(
        "Temporary PostgreSQL test data created"
    );
}

async function runTests() {

    try {

        // One connection preserves the temporary tables.

        pool = createPostgresPool(1);

        const database =
            await checkPostgresConnection(pool);

        assert.equal(
            database,
            "stock_alerts_test"
        );

        await redisClient.connect();

        console.log(
            "Connected to Benchmark Redis"
        );

        console.log(
            "PASS: PostgreSQL connection"
        );

        await createTestData();

        // Test active filtering and pagination.

        const alerts = [];

        for await (const alert of
            getActiveAlerts(pool, 2)) {

            alerts.push(alert);
        }

        assert.equal(alerts.length, 3);

        assert.deepEqual(

            alerts.map(alert => alert.alert_id),

            [960001, 960002, 960003]
        );

        console.log(
            "PASS: Active alerts filtering and pagination"
        );

        // Test database-to-event mapping.

        assert.deepEqual(alerts[0], {

            alert_id: 960001,

            user_id: 1,

            symbol: SYMBOL,

            target_price: "190.000000",

            direction: "above"
        });

        assert.throws(

            () => mapAlert({

                id: "9007199254740993",

                user_id: "1",

                symbol: SYMBOL,

                target_price: "190.000000",

                direction: "above"
            }),

            /unsafe/
        );

        console.log(
            "PASS: Field mapping and numeric safety"
        );

        // Warm up Redis from PostgreSQL.

        const result = await warmUpAlerts(
            getActiveAlerts(pool, 2)
        );

        const keys = getKeys(SYMBOL);

        assert.equal(result.totalAlerts, 3);

        assert.equal(result.storedAlerts, 3);

        assert.equal(result.skippedAlerts, 0);

        assert.equal(
            await redisClient.hLen(keys.data),
            3
        );

        assert.equal(
            await redisClient.zCard(keys.above),
            2
        );

        assert.equal(
            await redisClient.zCard(keys.below),
            1
        );

        console.log(
            "PASS: PostgreSQL to Redis warm-up"
        );

        // Trigger above and below alerts.

        await matchPrice({

            symbol: SYMBOL,

            current_price: "195.00"
        });

        await matchPrice({

            symbol: SYMBOL,

            current_price: "180.00"
        });

        const notifications =
            await redisClient.xRange(

                process.env.NOTIFICATION_STREAM,

                "-",

                "+"
            );

        assert.equal(
            notifications.length,
            2
        );

        const triggeredIds = notifications.map(
            message => JSON.parse(
                message.message.event
            ).data.alert_id
        );

        assert.deepEqual(

            triggeredIds,

            [960001, 960002]
        );

        assert.equal(
            await redisClient.hLen(keys.data),
            1
        );

        console.log(
            "PASS: Matching PostgreSQL-loaded alerts"
        );

        // Repeat warm-up while PostgreSQL still has
        // the original active status.

        const repeated = await warmUpAlerts(
            getActiveAlerts(pool, 2)
        );

        assert.equal(
            repeated.totalAlerts,
            3
        );

        assert.equal(
            repeated.storedAlerts,
            1
        );

        assert.equal(
            repeated.skippedAlerts,
            2
        );

        assert.equal(
            await redisClient.hLen(keys.data),
            1
        );

        await matchPrice({

            symbol: SYMBOL,

            current_price: "195.00"
        });

        await matchPrice({

            symbol: SYMBOL,

            current_price: "180.00"
        });

        assert.equal(

            await redisClient.xLen(
                process.env.NOTIFICATION_STREAM
            ),

            2
        );

        console.log(
            "PASS: Repeated warm-up and duplicate protection"
        );

        console.log(
            "\n===== PostgreSQL Integration Test Results ====="
        );

        console.log("Total Tests: 6");

        console.log("Passed: 6");

        console.log("Failed: 0");

        console.log("Database Alerts: 4");

        console.log("Active Alerts Loaded: 3");

        console.log("Inactive Alerts Excluded: 1");

        console.log("Triggered Alerts: 2");

        console.log("Remaining Active Redis Alerts: 1");

        console.log("Duplicate Trigger Events: 0");

    } catch (error) {

        console.error(
            "TEST FAILED:",
            error
        );

        process.exitCode = 1;

    } finally {

        if (redisClient.isOpen) {

            await redisClient.close();
        }

        if (pool) {

            await pool.end();
        }
    }
}

runTests();

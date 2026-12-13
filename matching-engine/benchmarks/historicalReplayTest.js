const assert = require("node:assert/strict");
const { randomUUID } = require("node:crypto");

// Isolated benchmark environment

process.env.REDIS_URL = (process.env.BENCHMARK_REDIS_URL || "redis://127.0.0.1:6380");

process.env.DB_HOST = "127.0.0.1";
process.env.DB_PORT = "5433";
process.env.DB_DATABASE = "stock_alerts_test";
process.env.DB_USERNAME = "stock_user";

const runId = randomUUID();

const SYMBOL =
    "HIST" +
    runId.replace(/-/g, "")
        .slice(0, 12)
        .toUpperCase();

const ALERT_STREAM =
    `benchmark.history.alerts.${runId}`;

const ALERT_GROUP =
    "history-test-group";

process.env.NOTIFICATION_STREAM =
    `benchmark.history.notifications.${runId}`;

const { redisClient } = require("../src/redis");

const {
    createPostgresPool,
    checkPostgresConnection
} = require("../src/postgres");

const {
    handleAlertEvent
} = require("../src/alertConsumer");

const {
    storeAlert,
    getKeys
} = require("../src/alertStore");

const {
    processBatch
} = require("../src/streamRecovery");

const { matchPrice } = require("../src/matcher");

const keys = getKeys(SYMBOL);

let pool;
let dbClient;
let backendPid;
let passed = 0;


// ========================================
// Test helpers
// ========================================

function pass(name) {

    passed++;

    console.log(`PASS: ${name}`);
}


function createAlert(id, price = "100.00") {

    return {
        alert_id: id,
        user_id: 1,
        symbol: SYMBOL,
        target_price: price,
        direction: "above"
    };
}


function createEvent(alert) {

    return {
        event_id: randomUUID(),
        event_type: "alert.created",
        occurred_at: new Date().toISOString(),
        version: 1,
        data: alert
    };
}


async function prepareDatabase() {

    await dbClient.query(
        "SET search_path TO pg_temp"
    );

    await dbClient.query(`
        CREATE TEMP TABLE alerts (
            id BIGINT PRIMARY KEY,
            user_id BIGINT NOT NULL,
            symbol VARCHAR(20),
            target_price DECIMAL(18,6),
            direction VARCHAR(10),
            status VARCHAR(20)
        );
    `);

    await dbClient.query(
        `
        INSERT INTO alerts
        VALUES
            (990001, 1, $1, 300, 'above', 'active'),
            (990002, 1, $1, 100, 'above', 'triggered'),
            (990003, 1, $1, 100, 'above', 'cancelled'),
            (990005, 1, $1, 350, 'above', 'active')
        `,
        [SYMBOL]
    );

    console.log(
        "Temporary PostgreSQL test data created"
    );
}


async function assertSameConnection() {

    const result = await dbClient.query(
        "SELECT pg_backend_pid() AS pid"
    );

    assert.equal(
        result.rows[0].pid,
        backendPid
    );
}


async function assertNotIndexed(id) {

    assert.equal(
        await redisClient.hGet(
            keys.data,
            String(id)
        ),
        null
    );

    assert.equal(
        await redisClient.zScore(
            keys.above,
            String(id)
        ),
        null
    );

    assert.equal(
        await redisClient.zScore(
            keys.below,
            String(id)
        ),
        null
    );
}


async function getGroupInfo() {

    const groups =
        await redisClient.xInfoGroups(
            ALERT_STREAM
        );

    return groups.find(
        item => item.name === ALERT_GROUP
    );
}


// ========================================
// Historical replay integration tests
// ========================================

async function runTests() {

    try {

        pool = createPostgresPool(1);

        // Reserve one PostgreSQL connection
        // throughout the entire test.

        dbClient = await pool.connect();

        const database =
            await checkPostgresConnection(
                dbClient
            );

        assert.equal(
            database,
            "stock_alerts_test"
        );

        const sessionResult =
            await dbClient.query(
                "SELECT pg_backend_pid() AS pid"
            );

        backendPid =
            sessionResult.rows[0].pid;

        console.log(
            `PostgreSQL Backend PID: ${backendPid}`
        );

        await redisClient.connect();

        console.log(
            "Connected to Benchmark Redis"
        );

        console.log(
            `Test stock symbol: ${SYMBOL}`
        );

        await prepareDatabase();


        // --------------------------------
        // Test 1: Current database values
        // override historical event values.
        // --------------------------------

        await handleAlertEvent(
            createEvent(
                createAlert(990001, "100.00")
            ),
            dbClient
        );

        const active = JSON.parse(
            await redisClient.hGet(
                keys.data,
                "990001"
            )
        );

        assert.equal(
            active.target_price,
            "300.000000"
        );

        assert.equal(
            await redisClient.zScore(
                keys.above,
                "990001"
            ),
            300
        );

        pass(
            "Current database values override historical data"
        );


        // --------------------------------
        // Test 2: Triggered alert replay
        // without a Redis tombstone.
        // --------------------------------

        await storeAlert(
            createAlert(990002)
        );

        assert.equal(
            Boolean(
                await redisClient.sIsMember(
                    keys.triggered,
                    "990002"
                )
            ),
            false
        );

        await handleAlertEvent(
            createEvent(
                createAlert(990002)
            ),
            dbClient
        );

        await assertNotIndexed(990002);

        pass(
            "Triggered alert replay without tombstone"
        );


        // --------------------------------
        // Test 3: Cancelled alert replay.
        // --------------------------------

        await storeAlert(
            createAlert(990003)
        );

        await handleAlertEvent(
            createEvent(
                createAlert(990003)
            ),
            dbClient
        );

        await assertNotIndexed(990003);

        pass(
            "Cancelled alert replay protection"
        );


        // --------------------------------
        // Test 4: Alert missing from
        // PostgreSQL.
        // --------------------------------

        await storeAlert(
            createAlert(990004)
        );

        await handleAlertEvent(
            createEvent(
                createAlert(990004)
            ),
            dbClient
        );

        await assertNotIndexed(990004);

        pass(
            "Missing database alert protection"
        );


        // --------------------------------
        // Test 5: Removed stale alerts
        // must not produce trigger events.
        // --------------------------------

        await matchPrice({
            symbol: SYMBOL,
            current_price: "195.00"
        });

        assert.equal(
            await redisClient.xLen(
                process.env.NOTIFICATION_STREAM
            ),
            0
        );

        pass(
            "Stale index removal prevents incorrect triggers"
        );


        // --------------------------------
        // Test 6: Database query failure
        // must preserve the pending event.
        // --------------------------------

        await redisClient.xGroupCreate(
            ALERT_STREAM,
            ALERT_GROUP,
            "0",
            { MKSTREAM: true }
        );

        await redisClient.xAdd(
            ALERT_STREAM,
            "*",
            {
                event: JSON.stringify(
                    createEvent(
                        createAlert(990005)
                    )
                )
            }
        );

        const batches =
            await redisClient.xReadGroup(
                ALERT_GROUP,
                "history-consumer",
                {
                    key: ALERT_STREAM,
                    id: ">"
                },
                { COUNT: 1 }
            );

        assert.ok(
            batches && batches.length > 0
        );

        const messages =
            batches[0].messages;

        assert.equal(
            messages.length,
            1
        );

        // Rename the temporary table using
        // the reserved PostgreSQL connection.

        await dbClient.query(
            "ALTER TABLE pg_temp.alerts " +
            "RENAME TO alerts_unavailable"
        );

        try {

            const failure =
                await processBatch(
                    ALERT_STREAM,
                    ALERT_GROUP,
                    messages,
                    event =>
                        handleAlertEvent(
                            event,
                            dbClient
                        )
                );

            assert.equal(
                failure.success,
                false
            );

            const info =
                await getGroupInfo();

            assert.equal(
                Number(info.pending),
                1
            );

            await assertNotIndexed(990005);

            // Ensure that PostgreSQL is still
            // using the original connection.

            await assertSameConnection();

            console.log(
                "PostgreSQL session preserved after query failure"
            );

        } finally {

            // Restore the temporary table
            // using exactly the same session.

            await dbClient.query(
                "ALTER TABLE pg_temp.alerts_unavailable " +
                "RENAME TO alerts"
            );

            console.log(
                "Temporary PostgreSQL table restored"
            );
        }

        pass(
            "Database failure preserves pending event"
        );


        // --------------------------------
        // Test 7: Retry after database
        // recovery.
        // --------------------------------

        await assertSameConnection();

        const recovered =
            await processBatch(
                ALERT_STREAM,
                ALERT_GROUP,
                messages,
                event =>
                    handleAlertEvent(
                        event,
                        dbClient
                    )
            );

        assert.equal(
            recovered.success,
            true
        );

        const recoveredInfo =
            await getGroupInfo();

        assert.equal(
            Number(recoveredInfo.pending),
            0
        );

        assert.equal(
            await redisClient.zScore(
                keys.above,
                "990005"
            ),
            350
        );

        pass(
            "Successful retry after database recovery"
        );


        // --------------------------------
        // Test 8: Redis-only compatibility.
        // --------------------------------

        await handleAlertEvent(
            createEvent(
                createAlert(990006, "500.00")
            )
        );

        assert.equal(
            await redisClient.zScore(
                keys.above,
                "990006"
            ),
            500
        );

        pass(
            "Redis-only compatibility"
        );


        // --------------------------------
        // Final validation
        // --------------------------------

        assert.equal(
            passed,
            8
        );

        assert.equal(
            await redisClient.hLen(keys.data),
            3
        );

        assert.equal(
            await redisClient.zCard(keys.above),
            3
        );

        assert.equal(
            await redisClient.zCard(keys.below),
            0
        );

        assert.equal(
            await redisClient.xLen(
                process.env.NOTIFICATION_STREAM
            ),
            0
        );

        const finalInfo =
            await getGroupInfo();

        assert.equal(
            Number(finalInfo.pending),
            0
        );

        await assertSameConnection();

        console.log(
            "\n===== Historical Replay Test Results ====="
        );

        console.log("Total Tests: 8");

        console.log(`Passed: ${passed}`);

        console.log("Failed: 0");

        console.log("Stale Alerts Removed: 3");

        console.log("Incorrect Trigger Events: 0");

        console.log("Remaining Pending Events: 0");

        console.log("Remaining Active Alerts: 3");

        console.log("PostgreSQL Validation: PASS");

        console.log("PostgreSQL Session Preservation: PASS");

        console.log(
            "Benchmark Redis data retained for inspection"
        );

    } catch (error) {

        console.error(
            "TEST FAILED:",
            error
        );

        console.log(
            `Passed Before Failure: ${passed}`
        );

        process.exitCode = 1;

    } finally {

        // Release the reserved connection
        // before closing the pool.

        if (dbClient) {

            dbClient.release();
        }

        if (redisClient.isOpen) {

            await redisClient.close();
        }

        if (pool) {

            await pool.end();
        }
    }
}

runTests();

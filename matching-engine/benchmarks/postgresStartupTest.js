const assert = require("node:assert/strict");
const { randomUUID } = require("node:crypto");
const { spawn } = require("node:child_process");
const { performance } = require("node:perf_hooks");
const { setTimeout: sleep } = require("node:timers/promises");
const path = require("node:path");

const { Pool } = require("pg");
const { createClient } = require("redis");

const REDIS_URL = (process.env.BENCHMARK_REDIS_URL || "redis://127.0.0.1:6380");

const runId = randomUUID();
const suffix = runId.replace(/-/g, "");
const schema = `startup_${suffix}`;

const SYMBOL =
    `ST${suffix.slice(0, 14).toUpperCase()}`;

const DB_PASSWORD = process.env.DB_PASSWORD;

const client = createClient({
    url: REDIS_URL
});

client.on("error", error => {
    console.error("Redis Error:", error.message);
});

let pool;
let currentEngine;

const activeId = 970001;
const belowId = 970002;
const inactiveId = 970003;
const streamAlertId = 970004;


// ========================================
// Test environment
// ========================================

function createStreams(name) {

    return {
        ALERT_STREAM:
            `benchmark.startup.${name}.alerts.${runId}`,

        PRICE_STREAM:
            `benchmark.startup.${name}.prices.${runId}`,

        NOTIFICATION_STREAM:
            `benchmark.startup.${name}.notifications.${runId}`,

        ALERT_GROUP: "startup-alerts-group",

        PRICE_GROUP: "startup-prices-group",

        ALERT_CONSUMER: "startup-alert-consumer",

        PRICE_CONSUMER: "startup-price-consumer"
    };
}

const disabledStreams = createStreams("disabled");
const enabledStreams = createStreams("enabled");
const failedStreams = createStreams("failure");


// ========================================
// Create isolated PostgreSQL data
// ========================================

async function prepareDatabase() {

    assert.ok(
        DB_PASSWORD,
        "DB_PASSWORD is required"
    );

    pool = new Pool({
        host: "127.0.0.1",
        port: 5433,
        database: "stock_alerts_test",
        user: "stock_user",
        password: DB_PASSWORD,
        connectionTimeoutMillis: 5000
    });

    const database = await pool.query(
        "SELECT current_database() AS name"
    );

    assert.equal(
        database.rows[0].name,
        "stock_alerts_test"
    );

    await pool.query(`
        CREATE SCHEMA ${schema};

        CREATE TABLE ${schema}.users (
            id BIGINT PRIMARY KEY
        );

        CREATE TABLE ${schema}.alerts (
            id BIGINT PRIMARY KEY,
            user_id BIGINT REFERENCES ${schema}.users(id),
            symbol VARCHAR(20),
            target_price DECIMAL(18,6),
            direction VARCHAR(10),
            status VARCHAR(20) DEFAULT 'active',
            triggered_at TIMESTAMP NULL,
            created_at TIMESTAMP DEFAULT NOW(),
            updated_at TIMESTAMP DEFAULT NOW()
        );

        CREATE INDEX ON ${schema}.alerts (symbol, status);

        INSERT INTO ${schema}.users (id)
        VALUES (1);
    `);

    // All alert.created events must have a
    // corresponding PostgreSQL record.

    await pool.query(
        `
        INSERT INTO ${schema}.alerts (
            id,
            user_id,
            symbol,
            target_price,
            direction,
            status
        )
        VALUES
            ($1, 1, $4, 190, 'above', 'active'),
            ($2, 1, $4, 180, 'below', 'active'),
            ($3, 1, $4, 170, 'above', 'triggered'),
            ($5, 1, $4, 195, 'above', 'active')
        `,
        [
            activeId,
            belowId,
            inactiveId,
            SYMBOL,
            streamAlertId
        ]
    );

    console.log(
        `Test PostgreSQL schema: ${schema}`
    );

    console.log(
        `Test stock symbol: ${SYMBOL}`
    );
}


// ========================================
// Start actual Matching Engine
// ========================================

function startEngine(
    streams,
    warmupEnabled,
    overrides = {}
) {

    const child = spawn(
        process.execPath,
        ["src/index.js"],
        {
            cwd: path.resolve(__dirname, ".."),

            env: {
                ...process.env,
                ...streams,

                REDIS_URL,

                POSTGRES_WARMUP_ENABLED:
                    String(warmupEnabled),

                DB_HOST: "127.0.0.1",
                DB_PORT: "5433",
                DB_DATABASE: "stock_alerts_test",
                DB_USERNAME: "stock_user",
                DB_PASSWORD,

                PGOPTIONS:
                    `-c search_path=${schema}`,

                ...overrides
            },

            stdio: ["ignore", "pipe", "pipe"]
        }
    );

    const engine = {
        child,
        output: "",
        error: null,
        closed: null
    };

    engine.closed = new Promise(resolve => {

        child.once("close", (code, signal) => {

            resolve({ code, signal });
        });
    });

    child.on("error", error => {
        engine.error = error;
    });

    child.stdout.on("data", data => {

        engine.output += data.toString();
        process.stdout.write(data);
    });

    child.stderr.on("data", data => {

        engine.output += data.toString();
        process.stderr.write(data);
    });

    currentEngine = engine;

    return engine;
}


// ========================================
// Wait for expected conditions
// ========================================

async function waitFor(
    condition,
    engine = null,
    timeoutMs = 40000
) {

    const start = performance.now();

    while (
        performance.now() - start < timeoutMs
    ) {

        if (engine?.error) {
            throw engine.error;
        }

        if (
            engine &&
            (
                engine.child.exitCode !== null ||
                engine.child.signalCode !== null
            )
        ) {

            throw new Error(
                "Matching Engine stopped unexpectedly"
            );
        }

        if (await condition()) {
            return;
        }

        await sleep(50);
    }

    throw new Error(
        "Expected condition timed out"
    );
}


async function waitForReady(engine, streams) {

    await waitFor(
        () =>

            engine.output.includes(
                `Waiting for new events: ${streams.ALERT_STREAM}`
            ) &&

            engine.output.includes(
                `Waiting for new events: ${streams.PRICE_STREAM}`
            ),

        engine
    );
}


async function stopEngine(engine) {

    if (
        engine.child.exitCode === null &&
        engine.child.signalCode === null
    ) {

        engine.child.kill();
    }

    const result = await engine.closed;

    if (currentEngine === engine) {
        currentEngine = null;
    }

    return result;
}


// ========================================
// Event generation
// ========================================

function createEvent(type, data) {

    return {
        event_id: randomUUID(),

        event_type: type,

        occurred_at:
            new Date().toISOString(),

        version: 1,

        data
    };
}


async function publishAlert(streams) {

    const event = createEvent(
        "alert.created",
        {
            alert_id: streamAlertId,

            user_id: 1,

            symbol: SYMBOL,

            target_price: "195.000000",

            direction: "above"
        }
    );

    return client.xAdd(
        streams.ALERT_STREAM,
        "*",
        {
            event: JSON.stringify(event)
        }
    );
}


async function publishPrice(streams, price) {

    const event = createEvent(
        "price.updated",
        {
            symbol: SYMBOL,

            current_price: price
        }
    );

    return client.xAdd(
        streams.PRICE_STREAM,
        "*",
        {
            event: JSON.stringify(event)
        }
    );
}


// ========================================
// Read consumer group statistics
// ========================================

async function groupDrained(stream, group) {

    const groups = await client.xInfoGroups(
        stream
    );

    const info = groups.find(
        item => item.name === group
    );

    return Boolean(
        info &&

        info.lag != null &&

        Number(info.lag) === 0 &&

        Number(info.pending) === 0
    );
}


async function getTriggers(streams) {

    const messages = await client.xRange(
        streams.NOTIFICATION_STREAM,
        "-",
        "+"
    );

    return messages.map(message =>

        JSON.parse(
            message.message.event
        )
    );
}


// ========================================
// Run startup integration tests
// ========================================

async function runTests() {

    try {

        await client.connect();

        console.log(
            "Connected to Benchmark Redis"
        );

        await prepareDatabase();

        const dataKey =
            `alerts:${SYMBOL}:data`;

        const triggeredKey =
            `alerts:${SYMBOL}:triggered`;

        const aboveKey =
            `alerts:${SYMBOL}:above`;

        const belowKey =
            `alerts:${SYMBOL}:below`;


        // --------------------------------
        // Test 1: Disabled warm-up
        // --------------------------------

        let engine = startEngine(
            disabledStreams,
            false,
            {
                DB_DATABASE:
                    `missing_${suffix}`
            }
        );

        await waitForReady(
            engine,
            disabledStreams
        );

        assert.ok(
            engine.output.includes(
                "PostgreSQL startup warm-up disabled"
            )
        );

        assert.equal(
            await client.hLen(dataKey),
            0
        );

        await publishPrice(
            disabledStreams,
            "195.00"
        );

        await waitFor(
            () => groupDrained(
                disabledStreams.PRICE_STREAM,
                disabledStreams.PRICE_GROUP
            ),

            engine
        );

        assert.equal(
            await client.xLen(
                disabledStreams.NOTIFICATION_STREAM
            ),
            0
        );

        await stopEngine(engine);

        console.log(
            "PASS: Startup with PostgreSQL disabled"
        );


        // --------------------------------
        // Prepare initial stream events
        // --------------------------------

        await client.xGroupCreate(
            enabledStreams.PRICE_STREAM,
            enabledStreams.PRICE_GROUP,
            "0",
            { MKSTREAM: true }
        );

        await publishAlert(enabledStreams);

        await publishPrice(
            enabledStreams,
            "195.00"
        );


        // --------------------------------
        // Test 2: Enabled warm-up
        // --------------------------------

        engine = startEngine(
            enabledStreams,
            true
        );

        await waitForReady(
            engine,
            enabledStreams
        );

        assert.ok(
            engine.output.includes(
                "PostgreSQL startup warm-up completed"
            )
        );

        // Three alerts are active in PostgreSQL.

        assert.ok(
            engine.output.includes(
                "Total Alerts: 3"
            )
        );

        console.log(
            "PASS: Automatic PostgreSQL warm-up"
        );


        // --------------------------------
        // Test 3: Active alert filtering
        // --------------------------------

        assert.equal(
            await client.hGet(
                dataKey,
                String(inactiveId)
            ),
            null
        );

        assert.equal(
            await client.zScore(
                aboveKey,
                String(inactiveId)
            ),
            null
        );

        const belowAlert = JSON.parse(
            await client.hGet(
                dataKey,
                String(belowId)
            )
        );

        assert.equal(
            belowAlert.alert_id,
            belowId
        );

        assert.equal(
            await client.zScore(
                belowKey,
                String(belowId)
            ),
            180
        );

        console.log(
            "PASS: Active alert filtering"
        );


        // --------------------------------
        // Test 4: Startup ordering
        // --------------------------------

        const warmupPosition =
            engine.output.indexOf(
                "PostgreSQL startup warm-up completed"
            );

        const catchupPosition =
            engine.output.indexOf(
                "Initial alert catch-up completed"
            );

        const pricePosition =
            engine.output.indexOf(
                `Waiting for new events: ${enabledStreams.PRICE_STREAM}`
            );

        const streamAlertPosition =
            engine.output.indexOf(
                `Alert stored: ${streamAlertId}`
            );

        assert.ok(
            warmupPosition >= 0
        );

        // The alert event must be processed
        // after PostgreSQL warm-up.

        assert.ok(
            streamAlertPosition > warmupPosition
        );

        // The alert event must be processed
        // before initial catch-up completes.

        assert.ok(
            streamAlertPosition < catchupPosition
        );

        assert.ok(
            catchupPosition > warmupPosition
        );

        assert.ok(
            pricePosition > catchupPosition
        );

        await waitFor(
            async () =>

                await groupDrained(
                    enabledStreams.ALERT_STREAM,
                    enabledStreams.ALERT_GROUP
                ) &&

                await groupDrained(
                    enabledStreams.PRICE_STREAM,
                    enabledStreams.PRICE_GROUP
                ),

            engine
        );

        console.log(
            "PASS: Initial alert catch-up and startup ordering"
        );


        // --------------------------------
        // Test 5: Database-loaded trigger
        // --------------------------------

        const triggers =
            await getTriggers(enabledStreams);

        const databaseTrigger = triggers.find(
            event =>
                event.data.alert_id === activeId
        );

        assert.ok(databaseTrigger);

        assert.equal(
            databaseTrigger.event_type,
            "alert.triggered"
        );

        assert.equal(
            databaseTrigger.data.current_price,
            "195.00"
        );

        assert.equal(
            Boolean(
                await client.sIsMember(
                    triggeredKey,
                    String(activeId)
                )
            ),
            true
        );

        console.log(
            "PASS: Triggering PostgreSQL-loaded alerts"
        );


        // --------------------------------
        // Test 6: Database-backed stream alert
        // --------------------------------

        const streamTrigger = triggers.find(
            event =>
                event.data.alert_id === streamAlertId
        );

        assert.ok(streamTrigger);

        assert.equal(
            streamTrigger.event_type,
            "alert.triggered"
        );

        assert.equal(
            streamTrigger.data.current_price,
            "195.00"
        );

        assert.equal(
            triggers.length,
            2
        );

        assert.equal(
            await client.hLen(dataKey),
            1
        );

        console.log(
            "PASS: Triggering database-backed stream alerts"
        );


        // --------------------------------
        // Test 7: Restart and replay
        // --------------------------------

        await stopEngine(engine);

        await publishAlert(enabledStreams);

        await publishPrice(
            enabledStreams,
            "195.00"
        );

        engine = startEngine(
            enabledStreams,
            true
        );

        await waitForReady(
            engine,
            enabledStreams
        );

        await waitFor(
            async () =>

                await groupDrained(
                    enabledStreams.ALERT_STREAM,
                    enabledStreams.ALERT_GROUP
                ) &&

                await groupDrained(
                    enabledStreams.PRICE_STREAM,
                    enabledStreams.PRICE_GROUP
                ),

            engine
        );

        // Two alerts were already triggered
        // before the restart.

        assert.ok(
            engine.output.includes(
                "Skipped Alerts: 2"
            )
        );

        const repeatedTriggers =
            await getTriggers(enabledStreams);

        assert.equal(
            repeatedTriggers.length,
            2
        );

        assert.deepEqual(
            repeatedTriggers
                .map(event => event.data.alert_id)
                .sort((a, b) => a - b),

            [activeId, streamAlertId]
        );

        assert.equal(
            await client.hLen(dataKey),
            1
        );

        await stopEngine(engine);

        console.log(
            "PASS: Restart and duplicate protection"
        );


        // --------------------------------
        // Test 8: Database failure
        // --------------------------------

        engine = startEngine(
            failedStreams,
            true,
            {
                DB_DATABASE:
                    `missing_${suffix}`
            }
        );

        await waitFor(
            () =>
                engine.child.exitCode !== null,

            null,

            15000
        );

        const failedResult =
            await stopEngine(engine);

        assert.equal(
            failedResult.code,
            1
        );

        assert.ok(
            engine.output.includes(
                "Matching Engine Error:"
            )
        );

        assert.ok(
            !engine.output.includes(
                "Matching Engine Started"
            )
        );

        assert.ok(
            !engine.output.includes(
                `Waiting for new events: ${failedStreams.PRICE_STREAM}`
            )
        );

        console.log(
            "PASS: PostgreSQL connection failure"
        );


        // --------------------------------
        // Final results
        // --------------------------------

        console.log(
            "\n===== PostgreSQL Startup Test Results ====="
        );

        console.log("Total Tests: 8");

        console.log("Passed: 8");

        console.log("Failed: 0");

        console.log("Database Active Alerts: 3");

        console.log("Inactive Alerts Excluded: 1");

        console.log("Stream Alerts Processed: 1");

        console.log("Published Trigger Events: 2");

        console.log("Duplicate Trigger Events: 0");

        console.log("Remaining Active Redis Alerts: 1");

        console.log("Remaining Pending Events: 0");

        console.log("Startup Ordering: PASS");

        console.log("Database Failure Handling: PASS");

        console.log(
            "Test data retained for inspection"
        );

    } catch (error) {

        console.error(
            "TEST FAILED:",
            error
        );

        process.exitCode = 1;

    } finally {

        if (currentEngine) {

            await stopEngine(currentEngine);
        }

        if (client.isOpen) {

            await client.close();
        }

        if (pool) {

            await pool.end();
        }
    }
}

runTests();

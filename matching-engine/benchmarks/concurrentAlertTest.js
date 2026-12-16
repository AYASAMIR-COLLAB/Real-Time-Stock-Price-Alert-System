const assert = require("node:assert/strict");
const { randomUUID } = require("node:crypto");
const { spawn } = require("node:child_process");
const { performance } = require("node:perf_hooks");
const { setTimeout: sleep } = require("node:timers/promises");
const path = require("node:path");

const { Pool } = require("pg");
const { createClient } = require("redis");


// ========================================
// Test configuration
// ========================================

const REDIS_URL =
    process.env.CONCURRENT_TEST_REDIS_URL ||
    "redis://127.0.0.1:6382/2";

const runId = randomUUID();
const suffix = runId.replace(/-/g, "");

const schema = `concurrent_${suffix}`;

const SYMBOL =
    `CON${suffix.slice(0, 12).toUpperCase()}`;

const ALERT_COUNT = 20;

const streams = {

    ALERT_STREAM:
        `benchmark.concurrent.alerts.${runId}`,

    PRICE_STREAM:
        `benchmark.concurrent.prices.${runId}`,

    NOTIFICATION_STREAM:
        `benchmark.concurrent.notifications.${runId}`,

    ALERT_GROUP: "concurrent-alerts-group",

    PRICE_GROUP: "concurrent-prices-group",

    ALERT_CONSUMER: "concurrent-alert-consumer",

    PRICE_CONSUMER: "concurrent-price-consumer"
};

const keys = {

    above: `alerts:${SYMBOL}:above`,

    below: `alerts:${SYMBOL}:below`,

    data: `alerts:${SYMBOL}:data`,

    triggered: `alerts:${SYMBOL}:triggered`
};

const redis = createClient({
    url: REDIS_URL
});

redis.on("error", error => {

    console.error(
        "Redis Error:",
        error.message
    );
});

let pool;
let engine;
let passed = 0;

let publishing = false;
let priceTask;
let publisherError;

let backgroundUpdates = 0;
let totalPriceUpdates = 0;

const alerts = Array.from(
    { length: ALERT_COUNT },
    (_, index) => ({

        alert_id: 992001 + index,

        user_id: 1,

        symbol: SYMBOL,

        target_price:
            index < 10
                ? "250.000000"
                : "150.000000",

        direction:
            index < 10
                ? "above"
                : "below"
    })
);


// ========================================
// Test helpers
// ========================================

function pass(name) {

    passed++;

    console.log(`PASS: ${name}`);
}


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


async function waitFor(
    condition,
    timeoutMs = 30000
) {

    const start = performance.now();

    while (
        performance.now() - start < timeoutMs
    ) {

        if (publisherError) {

            throw publisherError;
        }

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

        await sleep(25);
    }

    throw new Error(
        "Expected condition timed out"
    );
}


// ========================================
// PostgreSQL preparation
// ========================================

async function prepareDatabase() {

    assert.ok(
        process.env.DB_PASSWORD,
        "DB_PASSWORD is required"
    );

    pool = new Pool({

        host: "127.0.0.1",

        port: 5433,

        database: "stock_alerts_test",

        user: "stock_user",

        password: process.env.DB_PASSWORD,

        connectionTimeoutMillis: 5000
    });

    await pool.query(`
        CREATE SCHEMA ${schema};

        CREATE TABLE ${schema}.alerts (

            id BIGINT PRIMARY KEY,

            user_id BIGINT NOT NULL,

            symbol VARCHAR(20) NOT NULL,

            target_price DECIMAL(18,6) NOT NULL,

            direction VARCHAR(10) NOT NULL,

            status VARCHAR(20) NOT NULL
        );
    `);

    console.log(
        `Test PostgreSQL schema: ${schema}`
    );
}


async function insertNewAlerts() {

    // All records are committed before their
    // corresponding Redis events are published.

    await pool.query(
        `
        INSERT INTO ${schema}.alerts

        SELECT
            992000 + n,
            1,
            $1,
            CASE
                WHEN n <= 10 THEN 250
                ELSE 150
            END,
            CASE
                WHEN n <= 10 THEN 'above'
                ELSE 'below'
            END,
            'active'

        FROM generate_series(1, 20) AS g(n)
        `,
        [SYMBOL]
    );
}


// ========================================
// Matching Engine process
// ========================================

function startEngine() {

    const child = spawn(

        process.execPath,

        ["src/index.js"],

        {

            cwd: path.resolve(__dirname, ".."),

            env: {

                ...process.env,

                ...streams,

                REDIS_URL,

                POSTGRES_WARMUP_ENABLED: "true",

                REDIS_RECONCILIATION_ENABLED: "false",

                DB_HOST: "127.0.0.1",

                DB_PORT: "5433",

                DB_DATABASE: "stock_alerts_test",

                DB_USERNAME: "stock_user",

                DB_PASSWORD:
                    process.env.DB_PASSWORD,

                PGOPTIONS:
                    `-c search_path=${schema}`
            },

            stdio: ["ignore", "pipe", "pipe"]
        }
    );

    const instance = {

        child,

        output: "",

        error: null
    };

    instance.closed = new Promise(resolve => {

        child.once(
            "close",
            (code, signal) => {

                resolve({ code, signal });
            }
        );
    });

    child.on("error", error => {

        instance.error = error;
    });

    child.stdout.on("data", data => {

        instance.output += data.toString();

        process.stdout.write(data);
    });

    child.stderr.on("data", data => {

        instance.output += data.toString();

        process.stderr.write(data);
    });

    return instance;
}


async function waitForEngine() {

    await waitFor(
        () =>

            engine.output.includes(
                `Waiting for new events: ${streams.ALERT_STREAM}`
            ) &&

            engine.output.includes(
                `Waiting for new events: ${streams.PRICE_STREAM}`
            )
    );
}


async function stopEngine() {

    if (!engine) {

        return;
    }

    if (
        engine.child.exitCode === null &&
        engine.child.signalCode === null
    ) {

        engine.child.kill();
    }

    await engine.closed;
}


// ========================================
// Stream operations
// ========================================

async function publishPrice(price) {

    const id = await redis.xAdd(

        streams.PRICE_STREAM,

        "*",

        {

            event: JSON.stringify(
                createEvent(
                    "price.updated",
                    {
                        symbol: SYMBOL,

                        current_price: price
                    }
                )
            )
        }
    );

    totalPriceUpdates++;

    return id;
}


async function publishAlert(event) {

    return redis.xAdd(

        streams.ALERT_STREAM,

        "*",

        {

            event: JSON.stringify(event)
        }
    );
}


async function getTriggers() {

    const messages = await redis.xRange(

        streams.NOTIFICATION_STREAM,

        "-",

        "+"
    );

    return messages

        .map(message =>
            JSON.parse(message.message.event)
        )

        .filter(event =>
            event.event_type === "alert.triggered"
        );
}


async function getGroupInfo(stream, group) {

    const groups = await redis.xInfoGroups(
        stream
    );

    return groups.find(
        item => item.name === group
    );
}


async function groupDrained(stream, group) {

    const info =
        await getGroupInfo(stream, group);

    return Boolean(

        info &&

        info.lag != null &&

        Number(info.lag) === 0 &&

        Number(info.pending) === 0
    );
}


// ========================================
// Continuous price publisher
// ========================================

function startContinuousPrices() {

    publishing = true;

    priceTask = (async () => {

        while (publishing) {

            await Promise.all(

                Array.from(
                    { length: 5 },
                    () => publishPrice("200.00")
                )
            );

            backgroundUpdates += 5;

            await sleep(20);
        }

    })().catch(error => {

        publisherError = error;

        publishing = false;
    });
}


async function stopContinuousPrices() {

    publishing = false;

    if (priceTask) {

        await priceTask;
    }

    if (publisherError) {

        throw publisherError;
    }
}


// ========================================
// Concurrent creation tests
// ========================================

async function runTests() {

    try {

        assert.ok(

            [
                "redis://127.0.0.1:6382/2",
                "redis://127.0.0.1:6380/2"
            ].includes(REDIS_URL),

            "Use an isolated benchmark Redis database"
        );

        await redis.connect();

        console.log(
            `Connected to Redis: ${REDIS_URL}`
        );

        console.log(
            `Test symbol: ${SYMBOL}`
        );

        await prepareDatabase();

        engine = startEngine();

        await waitForEngine();


        // --------------------------------
        // Test 1: Empty startup
        // --------------------------------

        assert.ok(
            engine.output.includes("Total Alerts: 0")
        );

        assert.equal(
            await redis.hLen(keys.data),
            0
        );

        pass(
            "Matching Engine startup without existing alerts"
        );


        // --------------------------------
        // Test 2: Continuous price processing
        // --------------------------------

        await publishPrice("200.00");

        await waitFor(
            () => groupDrained(
                streams.PRICE_STREAM,
                streams.PRICE_GROUP
            )
        );

        startContinuousPrices();

        await waitFor(
            () => backgroundUpdates >= 20
        );

        const updatesBeforeCreation =
            backgroundUpdates;

        pass(
            "Continuous price publishing before alert creation"
        );


        // --------------------------------
        // Test 3: Create live alerts
        // --------------------------------

        const creationStart =
            performance.now();

        await insertNewAlerts();

        const events = alerts.map(alert => {

            // Deliberately stale event value.
            // PostgreSQL must override it.

            const data =
                alert.alert_id === 992001

                    ? {
                        ...alert,
                        target_price: "100.00"
                    }

                    : alert;

            return createEvent(
                "alert.created",
                data
            );
        });

        await Promise.all(
            events.map(publishAlert)
        );

        await waitFor(
            async () =>

                await redis.hLen(keys.data)
                    === ALERT_COUNT &&

                await groupDrained(
                    streams.ALERT_STREAM,
                    streams.ALERT_GROUP
                )
        );

        const creationTime =
            performance.now() - creationStart;

        pass(
            "New PostgreSQL alerts indexed during live price publishing"
        );


        // --------------------------------
        // Test 4: Correct indexes
        // --------------------------------

        assert.equal(
            await redis.zCard(keys.above),
            10
        );

        assert.equal(
            await redis.zCard(keys.below),
            10
        );

        for (const alert of alerts) {

            const indexKey =
                alert.direction === "above"
                    ? keys.above
                    : keys.below;

            assert.equal(

                await redis.zScore(
                    indexKey,
                    String(alert.alert_id)
                ),

                Number(alert.target_price)
            );

            const stored = JSON.parse(
                await redis.hGet(
                    keys.data,
                    String(alert.alert_id)
                )
            );

            assert.equal(
                stored.target_price,
                alert.target_price
            );

            assert.equal(
                stored.direction,
                alert.direction
            );
        }

        pass(
            "Correct live indexes and authoritative PostgreSQL values"
        );


        // --------------------------------
        // Test 5: No premature triggers
        // --------------------------------

        await waitFor(
            () =>
                backgroundUpdates >=
                updatesBeforeCreation + 20
        );

        assert.equal(
            (await getTriggers()).length,
            0
        );

        assert.equal(
            await redis.hLen(keys.data),
            ALERT_COUNT
        );

        pass(
            "No premature triggers during neutral price updates"
        );


        // --------------------------------
        // Test 6: Above and below matching
        // --------------------------------

        await publishPrice("260.00");

        await waitFor(
            async () =>
                (await getTriggers()).length >= 10
        );

        const aboveTriggers =
            await getTriggers();

        assert.equal(
            aboveTriggers.length,
            10
        );

        assert.ok(
            aboveTriggers.every(
                event =>

                    event.data.direction === "above" &&

                    Number(event.data.current_price)
                        === 260
            )
        );

        await publishPrice("140.00");

        await waitFor(
            async () =>
                (await getTriggers()).length >= 20
        );

        const triggers = await getTriggers();

        assert.equal(
            triggers.length,
            ALERT_COUNT
        );

        const actualIds = triggers
            .map(event => event.data.alert_id)
            .sort((a, b) => a - b);

        const expectedIds = alerts
            .map(alert => alert.alert_id)
            .sort((a, b) => a - b);

        assert.deepEqual(
            actualIds,
            expectedIds
        );

        const belowTriggers = triggers.filter(
            event => event.data.direction === "below"
        );

        assert.equal(
            belowTriggers.length,
            10
        );

        assert.ok(

            belowTriggers.every(
                event =>

                    Number(event.data.current_price)
                        === 140
            )
        );

        pass(
            "All twenty live alerts triggered correctly"
        );


        // --------------------------------
        // Test 7: Duplicate replay
        // --------------------------------

        await Promise.all(
            events.map(publishAlert)
        );

        await waitFor(
            () => groupDrained(
                streams.ALERT_STREAM,
                streams.ALERT_GROUP
            )
        );

        await publishPrice("260.00");

        await publishPrice("140.00");

        const updatesBeforeStop =
            backgroundUpdates;

        await waitFor(
            () =>
                backgroundUpdates >=
                updatesBeforeStop + 20
        );

        await stopContinuousPrices();

        await waitFor(
            () => groupDrained(
                streams.PRICE_STREAM,
                streams.PRICE_GROUP
            )
        );

        assert.equal(
            (await getTriggers()).length,
            ALERT_COUNT
        );

        assert.equal(
            await redis.sCard(keys.triggered),
            ALERT_COUNT
        );

        pass(
            "Duplicate alert and price replay protection"
        );


        // --------------------------------
        // Test 8: Final stream consistency
        // --------------------------------

        assert.equal(
            await redis.hLen(keys.data),
            0
        );

        assert.equal(
            await redis.zCard(keys.above),
            0
        );

        assert.equal(
            await redis.zCard(keys.below),
            0
        );

        assert.ok(
            await groupDrained(
                streams.ALERT_STREAM,
                streams.ALERT_GROUP
            )
        );

        assert.ok(
            await groupDrained(
                streams.PRICE_STREAM,
                streams.PRICE_GROUP
            )
        );

        const finalTriggers =
            await getTriggers();

        const uniqueIds = new Set(
            finalTriggers.map(
                event => event.data.alert_id
            )
        );

        assert.equal(
            uniqueIds.size,
            ALERT_COUNT
        );

        pass(
            "Final stream consistency and complete acknowledgements"
        );


        // --------------------------------
        // Final results
        // --------------------------------

        assert.equal(passed, 8);

        console.log(
            "\n===== Concurrent Alert Test Results ====="
        );

        console.log("Total Tests: 8");

        console.log(`Passed: ${passed}`);

        console.log("Failed: 0");

        console.log(`New Alerts Created: ${ALERT_COUNT}`);

        console.log("Above Alerts Triggered: 10");

        console.log("Below Alerts Triggered: 10");

        console.log(
            `Background Price Updates: ${backgroundUpdates}`
        );

        console.log(
            `Total Price Updates: ${totalPriceUpdates}`
        );

        console.log(
            `Published Trigger Events: ${finalTriggers.length}`
        );

        console.log(
            `Unique Triggered Alerts: ${uniqueIds.size}`
        );

        console.log("Premature Trigger Events: 0");

        console.log("Duplicate Trigger Events: 0");

        console.log("Missing Trigger Events: 0");

        console.log("Remaining Active Alerts: 0");

        console.log("Remaining Pending Events: 0");

        console.log("Remaining Stream Lag: 0");

        console.log(
            `Alert Creation and Indexing Time: ${creationTime.toFixed(2)} ms`
        );

        console.log(
            "Concurrent Alert Creation: PASS"
        );

        console.log(
            "Test data retained for inspection"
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

        publishing = false;

        if (priceTask) {

            await priceTask;
        }

        await stopEngine();

        if (redis.isOpen) {

            await redis.close();
        }

        if (pool) {

            await pool.end();
        }
    }
}

runTests();

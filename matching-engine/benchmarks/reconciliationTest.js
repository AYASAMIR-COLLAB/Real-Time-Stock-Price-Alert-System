const assert = require("node:assert/strict");
const { randomUUID } = require("node:crypto");
const { spawn } = require("node:child_process");
const { performance } = require("node:perf_hooks");
const { setTimeout: sleep } =
    require("node:timers/promises");

const path = require("node:path");

const { Pool } = require("pg");
const { createClient } = require("redis");

const REDIS_URL = (process.env.RECONCILIATION_REDIS_URL || "redis://127.0.0.1:6381");

const runId = randomUUID();
const suffix = runId.replace(/-/g, "");

const schema = `reconcile_${suffix}`;
const missingSchema = `missing_${suffix}`;

const SYMBOL =
    `REC${suffix.slice(0, 12).toUpperCase()}`;

const ORPHAN_SYMBOL = `${SYMBOL}X`;

const DB_PASSWORD = process.env.DB_PASSWORD;

const streams = {

    ALERT_STREAM:
        `benchmark.reconcile.alerts.${runId}`,

    PRICE_STREAM:
        `benchmark.reconcile.prices.${runId}`,

    NOTIFICATION_STREAM:
        `benchmark.reconcile.notifications.${runId}`,

    ALERT_GROUP: "reconcile-alerts-group",

    PRICE_GROUP: "reconcile-prices-group",

    ALERT_CONSUMER: "reconcile-alert-consumer",

    PRICE_CONSUMER: "reconcile-price-consumer"
};

const keys = {

    above: `alerts:${SYMBOL}:above`,

    below: `alerts:${SYMBOL}:below`,

    data: `alerts:${SYMBOL}:data`,

    triggered: `alerts:${SYMBOL}:triggered`,

    orphan: `alerts:${ORPHAN_SYMBOL}:above`,

    metadata: `alerts:${SYMBOL}:metadata`,

    unrelated: `cache:reconcile:${runId}`
};

const ids = {

    updated: 991001,

    inactive: 991002,

    missing: 991003,

    newActive: 991004,

    triggered: 991005,

    orphan: 991006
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
let currentEngine;

let legacyMessageId;
let initialPriceId;
let markerId;

let passed = 0;


// ========================================
// Test helpers
// ========================================

function pass(name) {

    passed++;

    console.log(`PASS: ${name}`);
}


function createAlert(id, price) {

    return {

        alert_id: id,

        user_id: 1,

        symbol: SYMBOL,

        target_price: price,

        direction: "above"
    };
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


async function seedIndexedAlert(id, price) {

    const alert = createAlert(id, price);

    await redis.multi()

        .hSet(
            keys.data,
            String(id),
            JSON.stringify(alert)
        )

        .zAdd(
            keys.above,
            {
                score: Number(price),
                value: String(id)
            }
        )

        .exec();
}


// ========================================
// Prepare isolated PostgreSQL schema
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

    const result = await pool.query(
        "SELECT current_database() AS name"
    );

    assert.equal(
        result.rows[0].name,
        "stock_alerts_test"
    );

    await pool.query(`
        CREATE SCHEMA ${schema};

        CREATE SCHEMA ${missingSchema};

        CREATE TABLE ${schema}.alerts (
            id BIGINT PRIMARY KEY,
            user_id BIGINT NOT NULL,
            symbol VARCHAR(20),
            target_price DECIMAL(18,6),
            direction VARCHAR(10),
            status VARCHAR(20)
        );
    `);

    await pool.query(
        `
        INSERT INTO ${schema}.alerts
        VALUES
            ($1, 1, $5, 300, 'above', 'active'),
            ($2, 1, $5, 100, 'above', 'triggered'),
            ($3, 1, $5, 350, 'above', 'active'),
            ($4, 1, $5, 120, 'above', 'active')
        `,
        [
            ids.updated,
            ids.inactive,
            ids.newActive,
            ids.triggered,
            SYMBOL
        ]
    );

    console.log(
        `Test PostgreSQL schema: ${schema}`
    );
}


// ========================================
// Prepare existing Redis state
// ========================================

async function prepareRedis() {

    // Existing alert has an outdated target.

    await seedIndexedAlert(
        ids.updated,
        "100.00"
    );

    // Inactive and missing database alerts.

    await seedIndexedAlert(
        ids.inactive,
        "100.00"
    );

    await seedIndexedAlert(
        ids.missing,
        "100.00"
    );

    // Orphan Sorted Set entry.

    await redis.zAdd(
        keys.orphan,
        {
            score: 100,
            value: String(ids.orphan)
        }
    );

    // Simulate an alert already triggered in
    // Redis but not yet updated in PostgreSQL.

    await redis.sAdd(
        keys.triggered,
        String(ids.triggered)
    );

    // Other keys must remain unchanged.

    await redis.set(
        keys.metadata,
        "preserve-metadata"
    );

    await redis.set(
        keys.unrelated,
        "preserve-unrelated-data"
    );

    // Create an existing alert consumer group.

    await redis.xGroupCreate(
        streams.ALERT_STREAM,
        streams.ALERT_GROUP,
        "0",
        { MKSTREAM: true }
    );

    // Historical alert event using legacy payload.

    legacyMessageId = await redis.xAdd(
        streams.ALERT_STREAM,
        "*",
        {
            payload: JSON.stringify(
                createEvent(
                    "alert.created",
                    createAlert(ids.inactive, "100.00")
                )
            )
        }
    );

    await redis.xReadGroup(
        streams.ALERT_GROUP,
        "previous-alert-consumer",
        {
            key: streams.ALERT_STREAM,
            id: ">"
        },
        { COUNT: 1 }
    );

    // Preserve an existing price consumer group
    // and one pending price event.

    await redis.xGroupCreate(
        streams.PRICE_STREAM,
        streams.PRICE_GROUP,
        "0",
        { MKSTREAM: true }
    );

    initialPriceId = await publishPrice("90.00");

    await redis.xReadGroup(
        streams.PRICE_GROUP,
        "previous-price-consumer",
        {
            key: streams.PRICE_STREAM,
            id: ">"
        },
        { COUNT: 1 }
    );

    // Preserve an existing notification entry.

    markerId = await redis.xAdd(
        streams.NOTIFICATION_STREAM,
        "*",
        {
            event: JSON.stringify(
                createEvent(
                    "benchmark.marker",
                    { marker: "preserve" }
                )
            )
        }
    );

    assert.equal(
        await redis.hLen(keys.data),
        3
    );

    assert.equal(
        Number(
            (await getGroupInfo(
                streams.ALERT_STREAM,
                streams.ALERT_GROUP
            )).pending
        ),
        1
    );

    assert.equal(
        Number(
            (await getGroupInfo(
                streams.PRICE_STREAM,
                streams.PRICE_GROUP
            )).pending
        ),
        1
    );

    console.log(
        "Stale Redis indexes and pending events prepared"
    );
}


// ========================================
// Engine process management
// ========================================

function startEngine(overrides = {}) {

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

                REDIS_RECONCILIATION_ENABLED: "true",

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
        error: null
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


async function waitForReady(engine) {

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
// Redis verification helpers
// ========================================

async function getGroupInfo(stream, group) {

    const groups =
        await redis.xInfoGroups(stream);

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


async function publishPrice(price) {

    return redis.xAdd(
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
}


async function getTriggers() {

    const messages = await redis.xRange(
        streams.NOTIFICATION_STREAM,
        "-",
        "+"
    );

    return messages

        .map(
            message =>
                JSON.parse(message.message.event)
        )

        .filter(
            event =>
                event.event_type === "alert.triggered"
        );
}


async function assertNotIndexed(id) {

    assert.equal(
        await redis.hGet(
            keys.data,
            String(id)
        ),
        null
    );

    assert.equal(
        await redis.zScore(
            keys.above,
            String(id)
        ),
        null
    );

    assert.equal(
        await redis.zScore(
            keys.below,
            String(id)
        ),
        null
    );
}


// ========================================
// Reconciliation integration tests
// ========================================

async function runTests() {

    try {

        await redis.connect();

        console.log(
            "Connected to isolated Reconciliation Redis"
        );

        await prepareDatabase();

        await prepareRedis();


        // --------------------------------
        // Test 1: Database schema preflight.
        // No indexes should be removed
        // if the alerts table is unavailable.
        // --------------------------------

        let engine = startEngine({

            PGOPTIONS:
                `-c search_path=${missingSchema}`
        });

        await waitFor(
            () =>
                engine.child.exitCode !== null,
            null,
            15000
        );

        const failed =
            await stopEngine(engine);

        assert.equal(
            failed.code,
            1
        );

        assert.ok(
            !engine.output.includes(
                "Redis startup index reconciliation started"
            )
        );

        assert.equal(
            await redis.hLen(keys.data),
            3
        );

        assert.equal(
            await redis.zScore(
                keys.above,
                String(ids.updated)
            ),
            100
        );

        pass(
            "Database preflight preserves existing indexes"
        );


        // --------------------------------
        // Test 2: Startup ordering.
        // --------------------------------

        engine = startEngine();

        await waitForReady(engine);

        const reconciliationPosition =
            engine.output.indexOf(
                "Redis startup index reconciliation completed"
            );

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
                `Waiting for new events: ${streams.PRICE_STREAM}`
            );

        assert.ok(
            reconciliationPosition >= 0
        );

        assert.ok(
            warmupPosition >
            reconciliationPosition
        );

        assert.ok(
            catchupPosition > warmupPosition
        );

        assert.ok(
            pricePosition > catchupPosition
        );

        pass(
            "Reconciliation and warm-up startup ordering"
        );


        // --------------------------------
        // Test 3: Stale index removal.
        // --------------------------------

        await assertNotIndexed(ids.inactive);

        await assertNotIndexed(ids.missing);

        assert.equal(
            await redis.exists(keys.orphan),
            0
        );

        pass(
            "Inactive, missing and orphan index removal"
        );


        // --------------------------------
        // Test 4: Active index reconstruction.
        // --------------------------------

        assert.equal(
            await redis.zScore(
                keys.above,
                String(ids.updated)
            ),
            300
        );

        const updated = JSON.parse(
            await redis.hGet(
                keys.data,
                String(ids.updated)
            )
        );

        assert.equal(
            updated.target_price,
            "300.000000"
        );

        assert.equal(
            await redis.zScore(
                keys.above,
                String(ids.newActive)
            ),
            350
        );

        assert.equal(
            await redis.hLen(keys.data),
            2
        );

        pass(
            "Active indexes rebuilt from PostgreSQL"
        );


        // --------------------------------
        // Test 5: Tombstone and metadata
        // preservation.
        // --------------------------------

        assert.equal(
            Boolean(
                await redis.sIsMember(
                    keys.triggered,
                    String(ids.triggered)
                )
            ),
            true
        );

        await assertNotIndexed(ids.triggered);

        assert.equal(
            await redis.get(keys.metadata),
            "preserve-metadata"
        );

        assert.equal(
            await redis.get(keys.unrelated),
            "preserve-unrelated-data"
        );

        pass(
            "Tombstone and unrelated key preservation"
        );


        // --------------------------------
        // Test 6: Stream, group and pending
        // message preservation.
        // --------------------------------

        await waitFor(
            async () =>

                await groupDrained(
                    streams.ALERT_STREAM,
                    streams.ALERT_GROUP
                ) &&

                await groupDrained(
                    streams.PRICE_STREAM,
                    streams.PRICE_GROUP
                ),

            engine
        );

        const legacyEntry =
            await redis.xRange(
                streams.ALERT_STREAM,
                legacyMessageId,
                legacyMessageId
            );

        assert.equal(
            legacyEntry.length,
            1
        );

        assert.ok(
            legacyEntry[0].message.payload
        );

        const originalPrice =
            await redis.xRange(
                streams.PRICE_STREAM,
                initialPriceId,
                initialPriceId
            );

        assert.equal(
            originalPrice.length,
            1
        );

        const originalMarker =
            await redis.xRange(
                streams.NOTIFICATION_STREAM,
                markerId,
                markerId
            );

        assert.equal(
            originalMarker.length,
            1
        );

        assert.equal(
            (await getTriggers()).length,
            0
        );

        pass(
            "Streams preserved and pending events recovered"
        );


        // --------------------------------
        // Test 7: Correct price matching.
        // --------------------------------

        await publishPrice("195.00");

        await waitFor(
            () => groupDrained(
                streams.PRICE_STREAM,
                streams.PRICE_GROUP
            ),
            engine
        );

        assert.equal(
            (await getTriggers()).length,
            0
        );

        await publishPrice("310.00");

        await publishPrice("360.00");

        await waitFor(
            () => groupDrained(
                streams.PRICE_STREAM,
                streams.PRICE_GROUP
            ),
            engine
        );

        const triggers =
            await getTriggers();

        assert.deepEqual(
            triggers.map(
                event => event.data.alert_id
            ),
            [
                ids.updated,
                ids.newActive
            ]
        );

        assert.equal(
            await redis.hLen(keys.data),
            0
        );

        pass(
            "Correct matching after full index rebuild"
        );


        // --------------------------------
        // Test 8: Repeated reconciliation.
        // --------------------------------

        await stopEngine(engine);

        engine = startEngine();

        await waitForReady(engine);

        await publishPrice("400.00");

        await waitFor(
            () => groupDrained(
                streams.PRICE_STREAM,
                streams.PRICE_GROUP
            ),
            engine
        );

        assert.equal(
            (await getTriggers()).length,
            2
        );

        assert.equal(
            await redis.hLen(keys.data),
            0
        );

        assert.equal(
            await redis.sCard(keys.triggered),
            3
        );

        pass(
            "Repeated reconciliation without duplicate triggers"
        );


        // --------------------------------
        // Final results.
        // --------------------------------

        assert.equal(
            passed,
            8
        );

        console.log(
            "\n===== Reconciliation Test Results ====="
        );

        console.log("Total Tests: 8");

        console.log(`Passed: ${passed}`);

        console.log("Failed: 0");

        console.log("Stale Alerts Removed: 2");

        console.log("Orphan Indexes Removed: 1");

        console.log("Active Alerts Rebuilt: 2");

        console.log("Published Trigger Events: 2");

        console.log("Incorrect Trigger Events: 0");

        console.log("Duplicate Trigger Events: 0");

        console.log("Remaining Active Alerts: 0");

        console.log("Preserved Trigger Tombstones: 3");

        console.log("Stream Preservation: PASS");

        console.log("Database Preflight: PASS");

        console.log("Startup Ordering: PASS");

        console.log(
            "Isolated test data retained for inspection"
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

        if (currentEngine) {

            await stopEngine(currentEngine);
        }

        if (redis.isOpen) {

            await redis.close();
        }

        if (pool) {

            await pool.end();
        }
    }
}

runTests();

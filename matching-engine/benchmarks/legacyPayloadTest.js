const assert = require("node:assert/strict");
const { randomUUID } = require("node:crypto");
const { spawn } = require("node:child_process");
const { setTimeout: sleep } = require("node:timers/promises");
const { performance } = require("node:perf_hooks");
const path = require("node:path");

const { createClient } = require("redis");

const {
    parseStreamEvent
} = require("../src/eventParser");

const REDIS_URL = (process.env.BENCHMARK_REDIS_URL || "redis://127.0.0.1:6380");

const runId = randomUUID();

const SYMBOL =
    "LEG" +
    runId.replace(/-/g, "")
        .slice(0, 12)
        .toUpperCase();

const streams = {

    ALERT_STREAM:
        `benchmark.legacy.alerts.${runId}`,

    PRICE_STREAM:
        `benchmark.legacy.prices.${runId}`,

    NOTIFICATION_STREAM:
        `benchmark.legacy.notifications.${runId}`,

    ALERT_GROUP: "legacy-alerts-group",

    ALERT_CONSUMER: "legacy-alert-consumer",

    PRICE_GROUP: "legacy-prices-group",

    PRICE_CONSUMER: "legacy-price-consumer"
};

const client = createClient({
    url: REDIS_URL
});

client.on("error", error => {
    console.error("Redis Error:", error.message);
});

let child;
let childClosed;
let engineOutput = "";
let childError;

let passed = 0;

const legacyAlertId = 980001;
const modernAlertId = 980002;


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


const legacyEvent = createEvent(
    "alert.created",
    {
        alert_id: legacyAlertId,
        user_id: 1,
        symbol: SYMBOL,
        target_price: "450.000000",
        direction: "above"
    }
);


const modernEvent = createEvent(
    "alert.created",
    {
        alert_id: modernAlertId,
        user_id: 1,
        symbol: SYMBOL,
        target_price: "400.000000",
        direction: "below"
    }
);


// ========================================
// Parser validation
// ========================================

function testParser() {

    const legacyJSON =
        JSON.stringify(legacyEvent);

    const modernJSON =
        JSON.stringify(modernEvent);

    assert.deepEqual(

        parseStreamEvent({
            message: {
                event: modernJSON
            }
        }),

        modernEvent
    );

    pass("Official event field");


    assert.deepEqual(

        parseStreamEvent({
            message: {
                payload: legacyJSON
            }
        }),

        legacyEvent
    );

    pass("Legacy payload field");


    assert.deepEqual(

        parseStreamEvent({
            message: {
                event: modernJSON,
                payload: legacyJSON
            }
        }),

        modernEvent
    );

    pass("Official field precedence");


    assert.throws(

        () => parseStreamEvent({
            message: {}
        }),

        /Missing or invalid/
    );

    assert.throws(

        () => parseStreamEvent({
            message: {
                event: "invalid JSON"
            }
        }),

        /Invalid event JSON/
    );

    assert.throws(

        () => parseStreamEvent({
            message: {
                payload: "invalid JSON"
            }
        }),

        /Invalid event JSON/
    );

    assert.throws(

        () => parseStreamEvent({
            message: {
                event: "invalid JSON",
                payload: legacyJSON
            }
        }),

        /Invalid event JSON/
    );

    assert.throws(

        () => parseStreamEvent({
            message: {
                event: "null"
            }
        }),

        /Invalid event envelope/
    );

    assert.throws(

        () => parseStreamEvent({
            message: {
                event: "[]"
            }
        }),

        /Invalid event envelope/
    );

    pass("Invalid message protection");
}


// ========================================
// Start actual Matching Engine
// ========================================

function startEngine() {

    child = spawn(

        process.execPath,

        ["src/index.js"],

        {

            cwd: path.resolve(__dirname, ".."),

            env: {

                ...process.env,

                ...streams,

                REDIS_URL,

                POSTGRES_WARMUP_ENABLED: "false"
            },

            stdio: ["ignore", "pipe", "pipe"]
        }
    );

    childClosed = new Promise(resolve => {

        child.once("close", resolve);
    });

    child.on("error", error => {

        childError = error;
    });

    child.stdout.on("data", data => {

        engineOutput += data.toString();

        process.stdout.write(data);
    });

    child.stderr.on("data", data => {

        engineOutput += data.toString();

        process.stderr.write(data);
    });
}


async function waitFor(
    condition,
    timeoutMs = 20000
) {

    const start = performance.now();

    while (
        performance.now() - start < timeoutMs
    ) {

        if (childError) {

            throw childError;
        }

        if (
            child &&
            (
                child.exitCode !== null ||
                child.signalCode !== null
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


async function groupDrained(stream, group) {

    const groups =
        await client.xInfoGroups(stream);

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


async function publishPrice(price) {

    const event = createEvent(
        "price.updated",
        {
            symbol: SYMBOL,
            current_price: price
        }
    );

    await client.xAdd(

        streams.PRICE_STREAM,

        "*",

        {
            event: JSON.stringify(event)
        }
    );
}


// ========================================
// Integration tests
// ========================================

async function runTests() {

    try {

        testParser();

        await client.connect();

        console.log(
            "Connected to Benchmark Redis"
        );

        console.log(`Test symbol: ${SYMBOL}`);

        const dataKey =
            `alerts:${SYMBOL}:data`;

        const aboveKey =
            `alerts:${SYMBOL}:above`;

        const belowKey =
            `alerts:${SYMBOL}:below`;

        const triggeredKey =
            `alerts:${SYMBOL}:triggered`;


        // Create an isolated consumer group.

        await client.xGroupCreate(

            streams.ALERT_STREAM,

            streams.ALERT_GROUP,

            "0",

            { MKSTREAM: true }
        );


        // Publish a legacy alert.

        const legacyMessageId =
            await client.xAdd(

                streams.ALERT_STREAM,

                "*",

                {
                    payload:
                        JSON.stringify(legacyEvent)
                }
            );


        // Simulate a previously failed consumer.

        await client.xReadGroup(

            streams.ALERT_GROUP,

            "old-legacy-consumer",

            {
                key: streams.ALERT_STREAM,
                id: ">"
            },

            { COUNT: 1 }
        );


        const beforeGroups =
            await client.xInfoGroups(
                streams.ALERT_STREAM
            );

        const beforeInfo =
            beforeGroups.find(
                item =>
                    item.name === streams.ALERT_GROUP
            );

        assert.equal(
            Number(beforeInfo.pending),
            1
        );


        // Publish a modern event after the
        // pending legacy event.

        await client.xAdd(

            streams.ALERT_STREAM,

            "*",

            {
                event:
                    JSON.stringify(modernEvent)
            }
        );


        // Start the matching engine.

        startEngine();

        await waitFor(

            () =>

                engineOutput.includes(
                    `Waiting for new events: ${streams.ALERT_STREAM}`
                ) &&

                engineOutput.includes(
                    `Waiting for new events: ${streams.PRICE_STREAM}`
                )
        );


        // Verify recovery and normal processing.

        await waitFor(

            () => groupDrained(
                streams.ALERT_STREAM,
                streams.ALERT_GROUP
            )
        );

        assert.equal(

            await client.hLen(dataKey),

            2
        );

        assert.equal(

            await client.zScore(
                aboveKey,
                String(legacyAlertId)
            ),

            450
        );

        assert.equal(

            await client.zScore(
                belowKey,
                String(modernAlertId)
            ),

            400
        );

        assert.deepEqual(

            JSON.parse(
                await client.hGet(
                    dataKey,
                    String(legacyAlertId)
                )
            ),

            legacyEvent.data
        );

        assert.deepEqual(

            JSON.parse(
                await client.hGet(
                    dataKey,
                    String(modernAlertId)
                )
            ),

            modernEvent.data
        );

        pass(
            "Pending legacy recovery and modern event processing"
        );


        // Match both alerts.

        await publishPrice("450.00");

        await publishPrice("400.00");

        await waitFor(

            () => groupDrained(
                streams.PRICE_STREAM,
                streams.PRICE_GROUP
            )
        );

        const notifications =
            await client.xRange(

                streams.NOTIFICATION_STREAM,

                "-",

                "+"
            );

        assert.equal(
            notifications.length,
            2
        );

        const triggers =
            notifications.map(message => {

                assert.ok(
                    message.message.event
                );

                assert.equal(
                    message.message.payload,
                    undefined
                );

                return JSON.parse(
                    message.message.event
                );
            });

        assert.deepEqual(

            triggers.map(
                event => event.data.alert_id
            ),

            [legacyAlertId, modernAlertId]
        );

        for (const trigger of triggers) {

            assert.equal(
                trigger.event_type,
                "alert.triggered"
            );
        }

        assert.equal(
            await client.hLen(dataKey),
            0
        );

        assert.equal(
            await client.sCard(triggeredKey),
            2
        );

        pass(
            "Correct triggering and official output format"
        );


        // Replay the original legacy event.

        await client.xAdd(

            streams.ALERT_STREAM,

            "*",

            {
                payload:
                    JSON.stringify(legacyEvent)
            }
        );

        await waitFor(

            () => groupDrained(
                streams.ALERT_STREAM,
                streams.ALERT_GROUP
            )
        );

        await publishPrice("450.00");

        await waitFor(

            () => groupDrained(
                streams.PRICE_STREAM,
                streams.PRICE_GROUP
            )
        );

        assert.equal(

            await client.xLen(
                streams.NOTIFICATION_STREAM
            ),

            2
        );

        assert.equal(
            await client.hLen(dataKey),
            0
        );


        // Confirm original stream entry
        // was preserved, not deleted.

        const originalMessage =
            await client.xRange(

                streams.ALERT_STREAM,

                legacyMessageId,

                legacyMessageId
            );

        assert.equal(
            originalMessage.length,
            1
        );

        assert.equal(

            originalMessage[0].message.payload,

            JSON.stringify(legacyEvent)
        );

        pass(
            "Legacy replay protection and stream preservation"
        );


        // Final report.

        assert.equal(passed, 7);

        console.log(
            "\n===== Legacy Payload Test Results ====="
        );

        console.log("Total Tests: 7");

        console.log(`Passed: ${passed}`);

        console.log("Failed: 0");

        console.log("Legacy Alerts Processed: 1");

        console.log("Modern Alerts Processed: 1");

        console.log("Recovered Legacy Messages: 1");

        console.log("Published Trigger Events: 2");

        console.log("Duplicate Trigger Events: 0");

        console.log("Remaining Pending Events: 0");

        console.log("Original Stream Entry Preserved: YES");

    } catch (error) {

        console.error(
            "TEST FAILED:",
            error
        );

        process.exitCode = 1;

    } finally {

        if (child) {

            if (
                child.exitCode === null &&
                child.signalCode === null
            ) {

                child.kill();
            }

            await childClosed;
        }

        if (client.isOpen) {

            await client.close();
        }
    }
}

runTests();

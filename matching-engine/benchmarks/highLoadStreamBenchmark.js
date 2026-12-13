const assert = require("node:assert/strict");
const { randomUUID } = require("node:crypto");
const { performance } = require("node:perf_hooks");
const { spawn } = require("node:child_process");
const { setTimeout: sleep } = require("node:timers/promises");
const path = require("node:path");

const { createClient } = require("redis");

const REDIS_URL = "redis://127.0.0.1:6380";

const TARGET_RATE = Number(process.argv[2] || 2000);
const DURATION_SECONDS = 10;
const BATCH_INTERVAL = 50;

const SYMBOL = "BENCH";
const PRICE = "190.00";

const runId = randomUUID();

const PRICE_STREAM =
    `benchmark.highload.prices.${runId}`;

const ALERT_STREAM =
    `benchmark.highload.alerts.${runId}`;

const NOTIFICATION_STREAM =
    `benchmark.highload.notifications.${runId}`;

const PRICE_GROUP = "highload-prices-group";
const ALERT_GROUP = "highload-alerts-group";

const client = createClient({
    url: REDIS_URL
});

client.on("error", error => {
    console.error("Redis Error:", error.message);
});

let engine;
let engineClosed;
let engineError;
let engineOutput = "";

let published = 0;
let maxBacklog = 0;

function createPriceEvent() {

    return {
        event_id: randomUUID(),
        event_type: "price.updated",
        occurred_at: new Date().toISOString(),
        version: 1,
        data: {
            symbol: SYMBOL,
            current_price: PRICE
        }
    };
}

async function startEngine() {

    // Create groups before publishing to avoid skipped events.

    await client.xGroupCreate(
        PRICE_STREAM,
        PRICE_GROUP,
        "0",
        { MKSTREAM: true }
    );

    await client.xGroupCreate(
        ALERT_STREAM,
        ALERT_GROUP,
        "0",
        { MKSTREAM: true }
    );

    engine = spawn(
        process.execPath,
        ["src/index.js"],
        {
            cwd: path.resolve(__dirname, ".."),

            env: {
                ...process.env,

                REDIS_URL,

                PRICE_STREAM,
                ALERT_STREAM,
                NOTIFICATION_STREAM,

                PRICE_GROUP,
                ALERT_GROUP,

                PRICE_CONSUMER: "highload-price-consumer",
                ALERT_CONSUMER: "highload-alert-consumer"
            },

            stdio: ["ignore", "pipe", "pipe"]
        }
    );

    engineClosed = new Promise(resolve => {
        engine.once("close", resolve);
    });

    engine.on("error", error => {
        engineError = error;
    });

    engine.stdout.on("data", data => {

        const output = data.toString();

        engineOutput += output;

        process.stdout.write(output);
    });

    engine.stderr.on("data", data => {

        process.stderr.write(data);
    });

    const deadline = performance.now() + 15000;

    while (performance.now() < deadline) {

        checkEngine();

        const priceReady = engineOutput.includes(
            `Waiting for new events: ${PRICE_STREAM}`
        );

        const alertReady = engineOutput.includes(
            `Waiting for new events: ${ALERT_STREAM}`
        );

        if (priceReady && alertReady) {

            console.log("\nMatching Engine is ready");

            return;
        }

        await sleep(100);
    }

    throw new Error("Matching Engine startup timeout");
}

function checkEngine() {

    if (engineError) {
        throw engineError;
    }

    if (
        engine.exitCode !== null ||
        engine.signalCode !== null
    ) {
        throw new Error("Matching Engine stopped unexpectedly");
    }
}

async function getStats() {

    const groups = await client.xInfoGroups(
        PRICE_STREAM
    );

    const info = groups.find(
        item => item.name === PRICE_GROUP
    );

    assert.ok(info, "Price group not found");

    assert.notEqual(
        info.lag,
        null,
        "Redis lag is unavailable"
    );

    assert.notEqual(info.lag, undefined);

    const unread = Number(info.lag);
    const pending = Number(info.pending);

    const backlog = unread + pending;

    const acknowledged = published - backlog;

    assert.ok(acknowledged >= 0);

    maxBacklog = Math.max(
        maxBacklog,
        backlog
    );

    return {
        unread,
        pending,
        backlog,
        acknowledged
    };
}

async function publishBatch(batchSize) {

    const requests = [];

    for (let i = 0; i < batchSize; i++) {

        const event = createPriceEvent();

        requests.push(
            client.xAdd(
                PRICE_STREAM,
                "*",
                {
                    event: JSON.stringify(event)
                }
            )
        );
    }

    await Promise.all(requests);

    published += batchSize;
}

async function runBenchmark() {

    try {

        assert.ok(
            [2000, 5000].includes(TARGET_RATE),
            "Target rate must be 2000 or 5000"
        );

        await client.connect();

        assert.equal(
            await client.hLen("alerts:BENCH:data"),
            100000
        );

        assert.equal(
            await client.zCard("alerts:BENCH:above"),
            100000
        );

        assert.equal(
            await client.zCard("alerts:BENCH:below"),
            0
        );

        // Verify that the test price matches no alerts.

        const matchingIds = await client.zRangeByScore(
            "alerts:BENCH:above",
            "-inf",
            Number(PRICE)
        );

        assert.equal(matchingIds.length, 0);

        console.log("Connected to Benchmark Redis");

        console.log(
            `Active Alerts: 100000`
        );

        console.log(
            `Target Rate: ${TARGET_RATE}/sec`
        );

        await startEngine();

        const batchesPerSecond =
            1000 / BATCH_INTERVAL;

        const batchSize =
            TARGET_RATE / batchesPerSecond;

        const totalBatches =
            DURATION_SECONDS * batchesPerSecond;

        const expectedEvents =
            TARGET_RATE * DURATION_SECONDS;

        console.log("\n===== Publishing Started =====");

        const started = performance.now();

        for (
            let batch = 1;
            batch <= totalBatches;
            batch++
        ) {

            checkEngine();

            await publishBatch(batchSize);

            const deadline =
                started + batch * BATCH_INTERVAL;

            const remaining =
                deadline - performance.now();

            if (remaining > 0) {

                await sleep(remaining);
            }

            if (batch % batchesPerSecond === 0) {

                const stats = await getStats();

                console.log(
                    `Published: ${published}` +
                    ` | ACK: ${stats.acknowledged}` +
                    ` | Unread: ${stats.unread}` +
                    ` | Pending: ${stats.pending}` +
                    ` | Backlog: ${stats.backlog}`
                );
            }
        }

        const afterPublish = await getStats();

        const publishingTime =
            performance.now() - started;

        const publishingRate =
            published / (publishingTime / 1000);

        const processingRate =
            afterPublish.acknowledged /
            (publishingTime / 1000);

        assert.equal(published, expectedEvents);

        assert.equal(
            await client.xLen(PRICE_STREAM),
            expectedEvents
        );

        console.log("\n===== After Publishing =====");

        console.log(`Published: ${published}`);

        console.log(
            `Acknowledged: ${afterPublish.acknowledged}`
        );

        console.log(
            `Unread: ${afterPublish.unread}`
        );

        console.log(
            `Pending: ${afterPublish.pending}`
        );

        console.log(
            `Backlog: ${afterPublish.backlog}`
        );

        console.log("\n===== Draining Backlog =====");

        const drainStarted = performance.now();

        let finalStats = afterPublish;

        while (
            finalStats.backlog > 0 &&
            performance.now() - drainStarted < 60000
        ) {

            checkEngine();

            await sleep(250);

            finalStats = await getStats();
        }

        const drainTime =
            performance.now() - drainStarted;

        const totalTime =
            performance.now() - started;

        const overallProcessingRate =
            finalStats.acknowledged /
            (totalTime / 1000);

        const triggerEvents =
            await client.xLen(NOTIFICATION_STREAM);

        const remainingAlerts =
            await client.hLen("alerts:BENCH:data");

        const completionRate =
            finalStats.acknowledged /
            published * 100;

        console.log(
            "\n===== High-Load Stream Benchmark Results ====="
        );

        console.log(`Target Rate: ${TARGET_RATE}/sec`);

        console.log(`Published Events: ${published}`);

        console.log(
            `Publishing Time: ${publishingTime.toFixed(2)} ms`
        );

        console.log(
            `Actual Publishing Rate: ${publishingRate.toFixed(2)}/sec`
        );

        console.log(
            `Processing Rate During Publishing: ${processingRate.toFixed(2)}/sec`
        );

        console.log(
            `Acknowledged After Publishing: ${afterPublish.acknowledged}`
        );

        console.log(
            `Backlog After Publishing: ${afterPublish.backlog}`
        );

        console.log(
            `Maximum Sampled Backlog: ${maxBacklog}`
        );

        console.log(
            `Drain Time: ${drainTime.toFixed(2)} ms`
        );

        console.log(
            `Total Execution Time: ${totalTime.toFixed(2)} ms`
        );

        console.log(
            `Overall Processing Rate: ${overallProcessingRate.toFixed(2)}/sec`
        );

        console.log(
            `Final Acknowledged Events: ${finalStats.acknowledged}`
        );

        console.log(
            `Remaining Unread Events: ${finalStats.unread}`
        );

        console.log(
            `Remaining Pending Events: ${finalStats.pending}`
        );

        console.log(
            `Completion Rate: ${completionRate.toFixed(2)}%`
        );

        console.log(
            `Remaining Active Alerts: ${remainingAlerts}`
        );

        console.log(
            `Triggered Events: ${triggerEvents}`
        );

        console.log(
            `Benchmark Stream: ${PRICE_STREAM}`
        );

        assert.equal(triggerEvents, 0);
        assert.equal(remainingAlerts, 100000);

        console.log(
            `Drain Status: ${
                finalStats.backlog === 0
                    ? "COMPLETE"
                    : "TIMEOUT"
            }`
        );

        if (finalStats.backlog > 0) {
            process.exitCode = 1;
        }

    } catch (error) {

        console.error(
            "BENCHMARK FAILED:",
            error
        );

        process.exitCode = 1;

    } finally {

        if (engine) {

            if (
                engine.exitCode === null &&
                engine.signalCode === null
            ) {
                engine.kill();
            }

            await engineClosed;
        }

        if (client.isOpen) {

            await client.close();
        }
    }
}

runBenchmark();

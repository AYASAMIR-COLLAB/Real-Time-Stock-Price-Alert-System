const assert = require("node:assert/strict");
const { randomUUID } = require("node:crypto");
const { performance } = require("node:perf_hooks");
const { spawn } = require("node:child_process");

const { setTimeout: sleep } =
    require("node:timers/promises");

const path = require("node:path");

const REDIS_URL = (process.env.BENCHMARK_REDIS_URL || "redis://127.0.0.1:6380");

process.env.REDIS_URL = REDIS_URL;

const {
    redisClient: client
} = require("../src/redis");

const {
    storeAlert,
    getKeys
} = require("../src/alertStore");

const STOCK_COUNT = 5000;
const ALERTS_PER_STOCK = 20;
const RATE = 5000;
const SECONDS = 60;
const INTERVAL_MS = 50;

const BATCH_SIZE =
    RATE * INTERVAL_MS / 1000;

const TOTAL_EVENTS =
    RATE * SECONDS;

const EXPECTED_TRIGGERS =
    10 * SECONDS;

const runId = randomUUID();

const prefix =
    `SUST${runId.replace(/-/g, "").toUpperCase()}`;

const PRICE_STREAM =
    `benchmark.sustained.prices.${runId}`;

const ALERT_STREAM =
    `benchmark.sustained.alerts.${runId}`;

const NOTIFICATION_STREAM =
    `benchmark.sustained.notifications.${runId}`;

const PRICE_GROUP = "sustained-prices-group";
const ALERT_GROUP = "sustained-alerts-group";

const symbols = Array.from(
    { length: STOCK_COUNT },

    (_, i) =>
        `${prefix}${String(i + 1).padStart(4, "0")}`
);

const expected = new Map();

let child;
let childClosed;
let childError;

let readyOutput = "";

let published = 0;
let maxSampledBacklog = 0;


// ========================================
// Alert generation
// ========================================

function specialSlot(stockIndex) {

    return Math.floor(stockIndex / 500) % 2 === 0
        ? 0
        : 10;
}

function alertId(stockIndex, slot) {

    return stockIndex * ALERTS_PER_STOCK + slot + 1;
}

function makeAlert(stockIndex, slot) {

    const above = slot < 10;

    const special =
        slot === specialSlot(stockIndex);

    return {

        alert_id: alertId(stockIndex, slot),

        user_id: stockIndex + 1,

        symbol: symbols[stockIndex],

        target_price: above
            ? (special ? "110.00" : "150.00")
            : (special ? "90.00" : "50.00"),

        direction: above ? "above" : "below"
    };
}


// ========================================
// Seed 100,000 active alerts
// ========================================

async function seedAlerts() {

    const start = performance.now();

    let stored = 0;

    for (
        let base = 0;
        base < STOCK_COUNT;
        base += 25
    ) {

        const jobs = [];

        for (
            let i = base;
            i < Math.min(base + 25, STOCK_COUNT);
            i++
        ) {

            for (
                let slot = 0;
                slot < ALERTS_PER_STOCK;
                slot++
            ) {

                jobs.push(
                    storeAlert(makeAlert(i, slot))
                );
            }
        }

        const results = await Promise.all(jobs);

        assert.ok(
            results.every(result => result === true),
            "Alert seed rejected"
        );

        stored += results.length;

        if (stored % 10000 === 0) {

            console.log(`Seeded: ${stored}`);
        }
    }

    assert.equal(
        stored,
        STOCK_COUNT * ALERTS_PER_STOCK
    );

    const counts = await getActiveCounts();

    assert.equal(counts.data, stored);

    assert.equal(counts.above, stored / 2);

    assert.equal(counts.below, stored / 2);

    console.log(
        `Seed complete: ${stored} alerts in ${
            (performance.now() - start).toFixed(2)
        } ms`
    );
}


// ========================================
// Verify active alert counts
// ========================================

async function getActiveCounts() {

    const totals = {
        data: 0,
        above: 0,
        below: 0
    };

    for (
        let base = 0;
        base < symbols.length;
        base += 100
    ) {

        const rows = await Promise.all(

            symbols
                .slice(base, base + 100)
                .map(symbol => {

                    const keys = getKeys(symbol);

                    return Promise.all([

                        client.hLen(keys.data),

                        client.zCard(keys.above),

                        client.zCard(keys.below)
                    ]);
                })
        );

        for (const [data, above, below] of rows) {

            totals.data += Number(data);

            totals.above += Number(above);

            totals.below += Number(below);
        }
    }

    return totals;
}


// ========================================
// Matching Engine monitoring
// ========================================

function checkEngine() {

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
}


// ========================================
// Start Matching Engine
// ========================================

async function startEngine() {

    for (const [stream, group] of [

        [PRICE_STREAM, PRICE_GROUP],

        [ALERT_STREAM, ALERT_GROUP]

    ]) {

        await client.xGroupCreate(
            stream,
            group,
            "0",
            { MKSTREAM: true }
        );
    }

    child = spawn(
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

                PRICE_CONSUMER:
                    "sustained-price-consumer",

                ALERT_CONSUMER:
                    "sustained-alert-consumer"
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

    let ready = false;

    child.stdout.on("data", data => {

        if (!ready) {

            readyOutput += data.toString();

            process.stdout.write(data);
        }
    });

    child.stderr.on("data", data => {

        process.stderr.write(data);
    });

    const deadline =
        performance.now() + 15000;

    while (performance.now() < deadline) {

        checkEngine();

        const priceReady = readyOutput.includes(
            `Waiting for new events: ${PRICE_STREAM}`
        );

        const alertReady = readyOutput.includes(
            `Waiting for new events: ${ALERT_STREAM}`
        );

        if (priceReady && alertReady) {

            ready = true;

            console.log(
                "Matching Engine is ready"
            );

            return;
        }

        await sleep(50);
    }

    throw new Error(
        "Matching Engine startup timeout"
    );
}


// ========================================
// Generate controlled price events
// ========================================

function makePrice(sequence) {

    const stockIndex =
        sequence % STOCK_COUNT;

    const cycle =
        Math.floor(sequence / STOCK_COUNT);

    const shouldTrigger =
        stockIndex % 500 === cycle;

    const slot =
        specialSlot(stockIndex);

    const price = shouldTrigger

        ? (slot === 0 ? "110.00" : "90.00")

        : "100.00";

    const event = {

        event_id: randomUUID(),

        event_type: "price.updated",

        occurred_at: new Date().toISOString(),

        version: 1,

        data: {

            symbol: symbols[stockIndex],

            current_price: price
        }
    };

    return {

        event,

        expectedAlert: shouldTrigger

            ? makeAlert(stockIndex, slot)

            : null
    };
}


// ========================================
// Publish price batches
// ========================================

async function publishBatch(firstSequence) {

    const batch = Array.from(

        { length: BATCH_SIZE },

        (_, i) => makePrice(firstSequence + i)
    );

    const ids = await Promise.all(

        batch.map(({ event }) =>

            client.xAdd(

                PRICE_STREAM,

                "*",

                {
                    event: JSON.stringify(event)
                }
            )
        )
    );

    for (let i = 0; i < batch.length; i++) {

        const {
            event,
            expectedAlert
        } = batch[i];

        if (expectedAlert) {

            assert.ok(
                !expected.has(expectedAlert.alert_id)
            );

            expected.set(
                expectedAlert.alert_id,
                {

                    alert: expectedAlert,

                    price: event.data.current_price,

                    inputId: ids[i]
                }
            );
        }
    }

    published += batch.length;
}


// ========================================
// Redis Streams statistics
// ========================================

async function getStats() {

    const groups = await client.xInfoGroups(
        PRICE_STREAM
    );

    const info = groups.find(
        group => group.name === PRICE_GROUP
    );

    assert.ok(
        info && info.lag != null,
        "Price group or lag unavailable"
    );

    const unread = Number(info.lag);

    const pending = Number(info.pending);

    const backlog = unread + pending;

    const acknowledged = published - backlog;

    assert.ok(
        acknowledged >= 0 &&
        acknowledged <= published
    );

    maxSampledBacklog = Math.max(
        maxSampledBacklog,
        backlog
    );

    return {
        unread,
        pending,
        backlog,
        acknowledged
    };
}


// ========================================
// Latency calculation
// ========================================

function streamTime(id) {

    return Number(id.split("-")[0]);
}

function percentile(sorted, p) {

    return sorted[
        Math.ceil(sorted.length * p) - 1
    ];
}


// ========================================
// Trigger validation
// ========================================

async function validateTriggers() {

    assert.equal(
        expected.size,
        EXPECTED_TRIGGERS
    );

    const notifications = await client.xRange(

        NOTIFICATION_STREAM,

        "-",

        "+"
    );

    const seenAlerts = new Set();

    const seenEvents = new Set();

    const latencies = [];

    let duplicates = 0;

    let unexpected = 0;

    let above = 0;

    let below = 0;

    for (const message of notifications) {

        const event = JSON.parse(
            message.message.event
        );

        assert.equal(
            event.event_type,
            "alert.triggered"
        );

        assert.equal(event.version, 1);

        assert.ok(

            typeof event.event_id === "string" &&

            event.event_id.length > 0
        );

        const data = event.data;

        const reference = expected.get(
            data.alert_id
        );

        if (
            seenAlerts.has(data.alert_id) ||
            seenEvents.has(event.event_id)
        ) {

            duplicates++;
        }

        seenEvents.add(event.event_id);

        seenAlerts.add(data.alert_id);

        if (!reference) {

            unexpected++;

            continue;
        }

        for (const key of [

            "alert_id",

            "user_id",

            "symbol",

            "target_price",

            "direction"

        ]) {

            assert.equal(

                data[key],

                reference.alert[key],

                `Invalid trigger field: ${key}`
            );
        }

        assert.equal(

            data.current_price,

            reference.price,

            "Incorrect triggering price"
        );

        const latency =

            streamTime(message.id) -

            streamTime(reference.inputId);

        assert.ok(

            Number.isFinite(latency) &&

            latency >= 0,

            "Invalid stream timestamp latency"
        );

        latencies.push(latency);

        if (data.direction === "above") {

            above++;

        } else {

            below++;
        }
    }

    const missing = [...expected.keys()].filter(

        id => !seenAlerts.has(id)

    ).length;

    console.log(
        "\n===== Trigger Validation ====="
    );

    console.log(
        `Expected Trigger Events: ${EXPECTED_TRIGGERS}`
    );

    console.log(
        `Published Trigger Events: ${notifications.length}`
    );

    console.log(`Above Triggers: ${above}`);

    console.log(`Below Triggers: ${below}`);

    console.log(`Missing Trigger Events: ${missing}`);

    console.log(
        `Unexpected Trigger Events: ${unexpected}`
    );

    console.log(
        `Duplicate Trigger Events: ${duplicates}`
    );

    assert.equal(missing, 0);

    assert.equal(unexpected, 0);

    assert.equal(duplicates, 0);

    assert.equal(
        notifications.length,
        EXPECTED_TRIGGERS
    );

    assert.equal(above, EXPECTED_TRIGGERS / 2);

    assert.equal(below, EXPECTED_TRIGGERS / 2);

    latencies.sort((a, b) => a - b);

    const avg = latencies.reduce(

        (sum, value) => sum + value,

        0

    ) / latencies.length;

    const within = latencies.filter(

        value => value < 1000

    ).length;

    console.log(
        "\n===== Redis Price-to-Trigger Latency ====="
    );

    console.log(`Samples: ${latencies.length}`);

    console.log(`Average: ${avg.toFixed(2)} ms`);

    console.log(`Minimum: ${latencies[0]} ms`);

    for (const p of [0.5, 0.95, 0.99]) {

        console.log(
            `P${p * 100}: ${percentile(latencies, p)} ms`
        );
    }

    console.log(`Maximum: ${latencies.at(-1)} ms`);

    console.log(

        `Below 1000 ms: ${within}/${latencies.length}` +

        ` (${(
            100 * within / latencies.length
        ).toFixed(2)}%)`
    );

    return within === latencies.length;
}


// ========================================
// Main benchmark
// ========================================

async function run() {

    try {

        await client.connect();

        console.log(
            `Connected to Benchmark Redis: ${new URL(REDIS_URL).host} | Database: ${new URL(REDIS_URL).pathname.slice(1) || "0"}`
        );

        console.log(`Run ID: ${runId}`);

        console.log(`Symbol Prefix: ${prefix}`);

        console.log(`Price Stream: ${PRICE_STREAM}`);

        console.log(`Alert Stream: ${ALERT_STREAM}`);

        console.log(
            `Notification Stream: ${NOTIFICATION_STREAM}`
        );

        await seedAlerts();

        await startEngine();

        console.log(
            "\n===== Sustained Publishing Started ====="
        );

        const start = performance.now();

        const batches =
            TOTAL_EVENTS / BATCH_SIZE;

        for (
            let batch = 0;
            batch < batches;
            batch++
        ) {

            checkEngine();

            await publishBatch(
                batch * BATCH_SIZE
            );

            const remaining =

                start +

                (batch + 1) * INTERVAL_MS -

                performance.now();

            if (remaining > 0) {

                await sleep(remaining);
            }

            if (
                (batch + 1) %
                (1000 / INTERVAL_MS) === 0
            ) {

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

        const publishingMs =
            performance.now() - start;

        assert.equal(published, TOTAL_EVENTS);

        assert.equal(
            await client.xLen(PRICE_STREAM),
            TOTAL_EVENTS
        );

        const drainStart = performance.now();

        let final = afterPublish;

        while (

            final.backlog > 0 &&

            performance.now() - drainStart < 60000
        ) {

            checkEngine();

            await sleep(100);

            final = await getStats();
        }

        const drainMs =
            performance.now() - drainStart;

        const totalMs =
            performance.now() - start;

        console.log(
            "\n===== Sustained Load Results ====="
        );

        console.log(
            `Stock Symbols: ${STOCK_COUNT}`
        );

        console.log(
            `Initial Active Alerts: ${
                STOCK_COUNT * ALERTS_PER_STOCK
            }`
        );

        console.log(`Target Rate: ${RATE}/sec`);

        console.log(`Published Events: ${published}`);

        console.log(
            `Publishing Time: ${publishingMs.toFixed(2)} ms`
        );

        console.log(

            `Actual Publishing Rate: ${
                (published * 1000 / publishingMs).toFixed(2)
            }/sec`
        );

        console.log(

            `Processing Rate During Publishing: ${
                (
                    afterPublish.acknowledged *
                    1000 / publishingMs
                ).toFixed(2)
            }/sec`
        );

        console.log(
            `Acknowledged After Publishing: ${
                afterPublish.acknowledged
            }`
        );

        console.log(
            `Backlog After Publishing: ${
                afterPublish.backlog
            }`
        );

        console.log(
            `Maximum Sampled Backlog: ${maxSampledBacklog}`
        );

        console.log(
            `Drain Time: ${drainMs.toFixed(2)} ms`
        );

        console.log(

            `Overall Processing Rate: ${
                (
                    final.acknowledged *
                    1000 / totalMs
                ).toFixed(2)
            }/sec`
        );

        console.log(
            `Final Acknowledged Events: ${final.acknowledged}`
        );

        console.log(
            `Remaining Unread Events: ${final.unread}`
        );

        console.log(
            `Remaining Pending Events: ${final.pending}`
        );

        console.log(

            `Completion Rate: ${
                (
                    final.acknowledged /
                    published * 100
                ).toFixed(2)
            }%`
        );

        assert.equal(
            final.backlog,
            0,
            "Drain timeout"
        );

        assert.equal(
            final.acknowledged,
            TOTAL_EVENTS
        );

        checkEngine();

        const latencyPassed =
            await validateTriggers();

        const remaining =
            await getActiveCounts();

        console.log(
            `Remaining Active Alerts: ${remaining.data}`
        );

        console.log(
            `Remaining Above Alerts: ${remaining.above}`
        );

        console.log(
            `Remaining Below Alerts: ${remaining.below}`
        );

        assert.equal(
            remaining.data,
            100000 - EXPECTED_TRIGGERS
        );

        assert.equal(
            remaining.above,
            50000 - EXPECTED_TRIGGERS / 2
        );

        assert.equal(
            remaining.below,
            50000 - EXPECTED_TRIGGERS / 2
        );

        console.log("Correctness Status: PASS");

        console.log(
            `Trigger Latency Status: ${
                latencyPassed ? "PASS" : "FAIL"
            }`
        );

        if (!latencyPassed) {

            process.exitCode = 1;
        }

        console.log(
            "Benchmark keys retained for inspection. " +
            "No production keys modified."
        );

    } catch (error) {

        console.error(
            "BENCHMARK FAILED:",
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

run();

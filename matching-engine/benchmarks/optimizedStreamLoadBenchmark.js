const { createClient } = require("redis");
const { randomUUID } = require("node:crypto");
const { performance } = require("node:perf_hooks");
const { setTimeout: sleep } = require("node:timers/promises");

const redisClient = createClient({
    url: "redis://127.0.0.1:6380"
});

const STREAM = "benchmark.optimized.prices.events";
const GROUP = "benchmark-optimized-prices-group";

const SYMBOL = "BENCH";
const TEST_PRICE = "190.00";

const UPDATES_PER_SECOND = 2000;
const DURATION_SECONDS = 2;

const BATCH_SIZE = 100;
const TOTAL_UPDATES =
    UPDATES_PER_SECOND * DURATION_SECONDS;

const BATCH_INTERVAL_MS =
    (BATCH_SIZE / UPDATES_PER_SECOND) * 1000;

redisClient.on("error", (error) => {
    console.error("Redis Error:", error.message);
});

async function getStatistics(label, sent) {

    const groups = await redisClient.xInfoGroups(STREAM);

    const group = groups.find(
        item => item.name === GROUP
    );

    if (!group) {
        throw new Error("Consumer group not found");
    }

    console.log(`\n===== ${label} =====`);
    console.log(`Published Events: ${sent}`);
    console.log(`Unread Events: ${group.lag}`);
    console.log(`Pending Events: ${group.pending}`);

    if (group.lag === null ||
        group.lag === undefined) {
        throw new Error("Consumer group lag unavailable");
    }

    const backlog = group.lag + group.pending;
    const acknowledged = sent - backlog;

    console.log(`Total Backlog: ${backlog}`);
    console.log(`Acknowledged Events: ${acknowledged}`);

    return acknowledged;
}

async function runLoadTest() {

    try {

        await redisClient.connect();

        console.log("Connected to Benchmark Redis");

        const groups = await redisClient.xInfoGroups(STREAM);

        if (!groups.some(item => item.name === GROUP)) {
            throw new Error("Start Matching Engine first");
        }

        if (await redisClient.xLen(STREAM) !== 0) {
            throw new Error("Use a fresh benchmark stream");
        }

        console.log("\n===== Load Test Configuration =====");
        console.log(`Target Rate: ${UPDATES_PER_SECOND}/sec`);
        console.log(`Duration: ${DURATION_SECONDS} seconds`);
        console.log(`Total Updates: ${TOTAL_UPDATES}`);

        let sent = 0;

        const start = performance.now();

        while (sent < TOTAL_UPDATES) {

            const batch = [];

            const count = Math.min(
                BATCH_SIZE,
                TOTAL_UPDATES - sent
            );

            for (let i = 0; i < count; i++) {

                const event = {
                    event_id: randomUUID(),
                    event_type: "price.updated",
                    occurred_at: new Date().toISOString(),
                    version: 1,
                    data: {
                        symbol: SYMBOL,
                        current_price: TEST_PRICE
                    }
                };

                batch.push(
                    redisClient.xAdd(STREAM, "*", {
                        event: JSON.stringify(event)
                    })
                );
            }

            await Promise.all(batch);

            sent += count;

            const deadline =
                start + (sent / BATCH_SIZE) * BATCH_INTERVAL_MS;

            await sleep(
                Math.max(0, deadline - performance.now())
            );
        }

        const elapsed = performance.now() - start;

        console.log("\n===== Publisher Results =====");
        console.log(`Published Updates: ${sent}`);
        console.log(`Execution Time: ${elapsed.toFixed(2)} ms`);

        console.log(
            `Actual Publishing Rate: ${
                (sent / (elapsed / 1000)).toFixed(2)
            } updates/sec`
        );

        const first = await getStatistics(
            "After Publishing", sent
        );

        const observationStart = performance.now();

        await sleep(10000);

        const second = await getStatistics(
            "After Observation", sent
        );

        const observationSeconds =
            (performance.now() - observationStart) / 1000;

        console.log(
            `Processing Throughput: ${
                ((second - first) / observationSeconds).toFixed(2)
            } updates/sec`
        );

        console.log(
            `Remaining Alerts: ${
                await redisClient.hLen("alerts:BENCH:data")
            }`
        );

    } catch (error) {

        console.error("Load Test Error:", error.message);
        process.exitCode = 1;

    } finally {

        if (redisClient.isOpen) {
            await redisClient.close();
        }
    }
}

runLoadTest();


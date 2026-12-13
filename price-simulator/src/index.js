const { performance } = require("node:perf_hooks");

const { setTimeout: sleep } =
    require("node:timers/promises");

const {
    redisClient,
    connectRedis
} = require("./redis");

const { createSimulator } = require("./simulator");

const {
    publishPriceBatch
} = require("./publisher");

const STOCK_COUNT = Number(
    process.env.STOCK_COUNT || 5000
);

const UPDATES_PER_SECOND = Number(
    process.env.UPDATES_PER_SECOND || 2000
);

const BATCH_INTERVAL_MS = Number(
    process.env.BATCH_INTERVAL_MS || 50
);

const RUN_DURATION_SECONDS = Number(
    process.env.RUN_DURATION_SECONDS || 0
);

let running = true;

process.once("SIGINT", () => {
    running = false;
});

process.once("SIGTERM", () => {
    running = false;
});

async function main() {

    try {

        if (
            !Number.isInteger(UPDATES_PER_SECOND) ||
            UPDATES_PER_SECOND < 1 ||
            UPDATES_PER_SECOND > 5000
        ) {
            throw new Error("Invalid update rate");
        }

        if (
            !Number.isInteger(BATCH_INTERVAL_MS) ||
            BATCH_INTERVAL_MS < 1 ||
            1000 % BATCH_INTERVAL_MS !== 0
        ) {
            throw new Error("Invalid batch interval");
        }

        if (
            !Number.isInteger(RUN_DURATION_SECONDS) ||
            RUN_DURATION_SECONDS < 0
        ) {
            throw new Error("Invalid run duration");
        }

        const simulator = createSimulator(STOCK_COUNT);

        await connectRedis();

        console.log("\n===== Price Simulator =====");

        console.log(
            `Stock Count: ${simulator.stockCount}`
        );

        console.log(
            `Target Rate: ${UPDATES_PER_SECOND}/sec`
        );

        console.log(
            `Batch Interval: ${BATCH_INTERVAL_MS} ms`
        );

        console.log(
            `Duration: ${
                RUN_DURATION_SECONDS === 0
                    ? "Continuous"
                    : RUN_DURATION_SECONDS + " seconds"
            }`
        );

        const batchesPerSecond =
            1000 / BATCH_INTERVAL_MS;

        const maxBatches =
            RUN_DURATION_SECONDS === 0
                ? Infinity
                : RUN_DURATION_SECONDS * batchesPerSecond;

        let batchNumber = 0;
        let published = 0;

        let lastReportedCount = 0;

        const startTime = performance.now();

        let lastReportTime = startTime;

        while (
            running &&
            batchNumber < maxBatches
        ) {

            const previousTarget = Math.floor(
                batchNumber *
                UPDATES_PER_SECOND /
                batchesPerSecond
            );

            const nextTarget = Math.floor(
                (batchNumber + 1) *
                UPDATES_PER_SECOND /
                batchesPerSecond
            );

            const batchSize =
                nextTarget - previousTarget;

            if (batchSize > 0) {

                const prices =
                    simulator.generatePrices(batchSize);

                published +=
                    await publishPriceBatch(prices);
            }

            batchNumber++;

            const deadline =
                startTime +
                batchNumber * BATCH_INTERVAL_MS;

            const remainingTime =
                deadline - performance.now();

            if (remainingTime > 0 && running) {

                await sleep(remainingTime);
            }

            const now = performance.now();

            if (now - lastReportTime >= 1000) {

                const intervalUpdates =
                    published - lastReportedCount;

                const intervalSeconds =
                    (now - lastReportTime) / 1000;

                const rate =
                    intervalUpdates / intervalSeconds;

                console.log(
                    `Published: ${published} | Rate: ${rate.toFixed(2)}/sec`
                );

                lastReportedCount = published;
                lastReportTime = now;
            }
        }

        const executionTime =
            performance.now() - startTime;

        const averageRate =
            published / (executionTime / 1000);

        console.log("\n===== Simulator Results =====");

        console.log(
            `Total Stocks: ${simulator.stockCount}`
        );

        console.log(
            `Target Rate: ${UPDATES_PER_SECOND}/sec`
        );

        console.log(
            `Published Updates: ${published}`
        );

        console.log(
            `Execution Time: ${executionTime.toFixed(2)} ms`
        );

        console.log(
            `Actual Publishing Rate: ${averageRate.toFixed(2)} updates/sec`
        );

    } catch (error) {

        console.error(
            "Simulator Error:",
            error.message
        );

        process.exitCode = 1;

    } finally {

        if (redisClient.isOpen) {

            await redisClient.close();
        }
    }
}

main();

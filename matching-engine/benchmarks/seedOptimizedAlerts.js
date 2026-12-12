const { createClient } = require("redis");
const { performance } = require("node:perf_hooks");

const redisClient = createClient({
    url: "redis://127.0.0.1:6380"
});

const TOTAL_ALERTS = 100000;
const BATCH_SIZE = 1000;
const SYMBOL = "BENCH";

const ABOVE_KEY = `alerts:${SYMBOL}:above`;
const BELOW_KEY = `alerts:${SYMBOL}:below`;
const DATA_KEY = `alerts:${SYMBOL}:data`;

redisClient.on("error", (error) => {
    console.error("Redis Error:", error.message);
});

async function seedAlerts() {

    try {

        await redisClient.connect();

        console.log("Connected to Benchmark Redis");
        console.log(`Creating ${TOTAL_ALERTS} optimized alerts...`);

        const startTime = performance.now();

        for (let i = 1; i <= TOTAL_ALERTS; i += BATCH_SIZE) {

            const dataBatch = {};
            const sortedSetBatch = [];

            const end = Math.min(
                i + BATCH_SIZE - 1,
                TOTAL_ALERTS
            );

            for (let j = i; j <= end; j++) {

                const alert = {
                    alert_id: j,
                    user_id: j,
                    symbol: SYMBOL,
                    target_price: "250.00",
                    direction: "above"
                };

                dataBatch[String(j)] = JSON.stringify(alert);

                sortedSetBatch.push({
                    score: 250,
                    value: String(j)
                });
            }

            await redisClient.multi()

                .hSet(DATA_KEY, dataBatch)

                .zAdd(ABOVE_KEY, sortedSetBatch)

                .exec();

            console.log(
                `Inserted ${end}/${TOTAL_ALERTS} alerts`
            );
        }

        const totalTime = performance.now() - startTime;

        const aboveCount =
            await redisClient.zCard(ABOVE_KEY);

        const belowCount =
            await redisClient.zCard(BELOW_KEY);

        const dataCount =
            await redisClient.hLen(DATA_KEY);

        console.log("\n===== Optimized Seed Results =====");

        console.log(`Symbol: ${SYMBOL}`);
        console.log(`Above Alerts: ${aboveCount}`);
        console.log(`Below Alerts: ${belowCount}`);
        console.log(`Stored Alert Details: ${dataCount}`);

        console.log(
            `Execution Time: ${totalTime.toFixed(2)} ms`
        );

        if (
            aboveCount !== TOTAL_ALERTS ||
            belowCount !== 0 ||
            dataCount !== TOTAL_ALERTS
        ) {
            throw new Error("Unexpected alert count");
        }

    } catch (error) {

        console.error("Seed Error:", error.message);

        process.exitCode = 1;

    } finally {

        if (redisClient.isOpen) {
            await redisClient.close();
        }
    }
}

seedAlerts();

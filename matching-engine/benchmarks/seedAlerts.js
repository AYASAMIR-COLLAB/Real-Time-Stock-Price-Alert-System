const { createClient } = require("redis");
const { performance } = require("node:perf_hooks");

const redisClient = createClient({
    url: "redis://127.0.0.1:6380"
});

const TOTAL_ALERTS = 100000;
const BATCH_SIZE = 1000;
const SYMBOL = "BENCH";
const KEY = `alerts:${SYMBOL}`;

redisClient.on("error", (error) => {
    console.error("Redis Error:", error.message);
});

async function seedAlerts() {

    try {

        await redisClient.connect();

        console.log("Connected to Benchmark Redis");
        console.log(`Creating ${TOTAL_ALERTS} alerts...`);

        const startTime = performance.now();

        for (let i = 1; i <= TOTAL_ALERTS; i += BATCH_SIZE) {

            const batch = {};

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

                batch[String(j)] = JSON.stringify(alert);
            }

            await redisClient.hSet(KEY, batch);

            console.log(
                `Inserted ${end}/${TOTAL_ALERTS} alerts`
            );
        }

        const totalTime = performance.now() - startTime;
        const storedAlerts = await redisClient.hLen(KEY);

        console.log("\n===== Seed Results =====");
        console.log(`Symbol: ${SYMBOL}`);
        console.log(`Total Alerts: ${storedAlerts}`);
        console.log(`Execution Time: ${totalTime.toFixed(2)} ms`);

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

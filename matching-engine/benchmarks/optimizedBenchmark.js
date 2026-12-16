const { performance } = require("node:perf_hooks");

process.env.REDIS_URL = "redis://127.0.0.1:6380";

process.env.NOTIFICATION_STREAM =
    "benchmark.optimized.notifications.events";

const { redisClient } = require("../src/redis");
const { matchPrice } = require("../src/matcher");

const SYMBOL = "BENCH";
const TEST_PRICE = "190.00";

const EXPECTED_ALERTS = 100000;

const WARMUP_ITERATIONS = 5;
const TEST_ITERATIONS = 30;

const ABOVE_KEY = `alerts:${SYMBOL}:above`;
const BELOW_KEY = `alerts:${SYMBOL}:below`;
const DATA_KEY = `alerts:${SYMBOL}:data`;

function percentile(values, p) {

    const sorted = [...values].sort((a, b) => a - b);

    const index = Math.ceil(
        (p / 100) * sorted.length
    ) - 1;

    return sorted[Math.max(0, index)];
}

async function runBenchmark() {

    try {

        await redisClient.connect();

        console.log("Connected to Benchmark Redis");

        const aboveCount =
            await redisClient.zCard(ABOVE_KEY);

        const belowCount =
            await redisClient.zCard(BELOW_KEY);

        const alertCount =
            await redisClient.hLen(DATA_KEY);

        if (
            alertCount !== EXPECTED_ALERTS ||
            aboveCount !== EXPECTED_ALERTS ||
            belowCount !== 0
        ) {

            throw new Error(
                "Unexpected optimized alert count"
            );
        }

        const priceData = {
            symbol: SYMBOL,
            current_price: TEST_PRICE
        };

        const initialEvents = await redisClient.xLen(
            process.env.NOTIFICATION_STREAM
        );

        console.log(`Total Alerts: ${alertCount}`);
        console.log(`Test Price: $${TEST_PRICE}`);

        console.log("\n===== Warm-up =====");

        for (let i = 0; i < WARMUP_ITERATIONS; i++) {

            await matchPrice(priceData);

            console.log(
                `Warm-up ${i + 1}/${WARMUP_ITERATIONS}`
            );
        }

        console.log("\n===== Optimized Benchmark =====");

        const latencies = [];

        const initialMemory =
            process.memoryUsage().rss;

        const cpuStart = process.cpuUsage();

        const benchmarkStart = performance.now();

        for (let i = 0; i < TEST_ITERATIONS; i++) {

            const start = performance.now();

            await matchPrice(priceData);

            latencies.push(
                performance.now() - start
            );
        }

        const totalTime =
            performance.now() - benchmarkStart;

        const cpuUsage = process.cpuUsage(cpuStart);

        const finalMemory =
            process.memoryUsage().rss;

        const averageLatency =
            latencies.reduce(
                (sum, value) => sum + value, 0
            ) / latencies.length;

        const throughput =
            TEST_ITERATIONS / (totalTime / 1000);

        const cpuPercentage =
            ((cpuUsage.user + cpuUsage.system)
            / (totalTime * 1000)) * 100;

        const remainingAlerts =
            await redisClient.hLen(DATA_KEY);

        const remainingAbove =
            await redisClient.zCard(ABOVE_KEY);

        const finalEvents = await redisClient.xLen(
            process.env.NOTIFICATION_STREAM
        );

        console.log("\n===== Benchmark Results =====");

        console.log("Data Structure: Redis Sorted Sets + Hash");

        console.log("Algorithm: Score-based Range Query");

        console.log(`Total Alerts: ${alertCount}`);

        console.log(`Test Iterations: ${TEST_ITERATIONS}`);

        console.log(
            `Total Execution Time: ${totalTime.toFixed(2)} ms`
        );

        console.log(
            `Average Latency: ${averageLatency.toFixed(2)} ms`
        );

        console.log(
            `Minimum Latency: ${Math.min(...latencies).toFixed(2)} ms`
        );

        console.log(
            `Maximum Latency: ${Math.max(...latencies).toFixed(2)} ms`
        );

        console.log(
            `P50 Latency: ${percentile(latencies, 50).toFixed(2)} ms`
        );

        console.log(
            `P95 Latency: ${percentile(latencies, 95).toFixed(2)} ms`
        );

        console.log(
            `P99 Latency: ${percentile(latencies, 99).toFixed(2)} ms`
        );

        console.log(
            `Throughput: ${throughput.toFixed(2)} updates/sec`
        );

        console.log(
            `Node.js CPU Usage: ${cpuPercentage.toFixed(2)}%`
        );

        console.log(
            `Initial RSS Memory: ${(initialMemory / 1024 / 1024).toFixed(2)} MiB`
        );

        console.log(
            `Final RSS Memory: ${(finalMemory / 1024 / 1024).toFixed(2)} MiB`
        );

        console.log(
            `Remaining Alerts: ${remainingAlerts}`
        );

        console.log(
            `Triggered Events: ${finalEvents - initialEvents}`
        );

        if (
            remainingAlerts !== EXPECTED_ALERTS ||
            remainingAbove !== EXPECTED_ALERTS ||
            finalEvents !== initialEvents
        ) {

            throw new Error(
                "Alert state changed during benchmark"
            );
        }

    } catch (error) {

        console.error("Benchmark Error:", error.message);

        process.exitCode = 1;

    } finally {

        if (redisClient.isOpen) {
            await redisClient.close();
        }
    }
}

runBenchmark();

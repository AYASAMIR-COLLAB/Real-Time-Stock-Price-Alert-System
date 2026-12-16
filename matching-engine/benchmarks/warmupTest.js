const assert = require("node:assert/strict");
const { randomUUID } = require("node:crypto");

process.env.REDIS_URL = (process.env.BENCHMARK_REDIS_URL || "redis://127.0.0.1:6380");

const runId = randomUUID();

process.env.NOTIFICATION_STREAM =
    `benchmark.warmup.notifications.${runId}`;

const { redisClient } = require("../src/redis");

const { warmUpAlerts } = require("../src/warmup");

const { getKeys } = require("../src/alertStore");

const { matchPrice } = require("../src/matcher");

const SYMBOL =
    `WARMTEST${runId.replace(/-/g, "").toUpperCase()}`;

const keys = getKeys(SYMBOL);

function createAlert(id, targetPrice, direction) {

    return {
        alert_id: id,
        user_id: 1,
        symbol: SYMBOL,
        target_price: targetPrice,
        direction
    };
}

async function runTests() {

    try {

        await redisClient.connect();

        console.log("Connected to Benchmark Redis");

        // Simulated database records.

        const alerts = [
            createAlert(930001, "190.00", "above"),
            createAlert(930002, "180.00", "below"),
            createAlert(930003, "250.00", "above")
        ];

        // Test 1: Load active alerts.

        const firstResult = await warmUpAlerts(alerts);

        assert.equal(firstResult.totalAlerts, 3);
        assert.equal(firstResult.storedAlerts, 3);
        assert.equal(firstResult.skippedAlerts, 0);

        assert.equal(
            await redisClient.hLen(keys.data),
            3
        );

        assert.equal(
            await redisClient.zCard(keys.above),
            2
        );

        assert.equal(
            await redisClient.zCard(keys.below),
            1
        );

        console.log("PASS: Active alert loading");

        // Test 2: Repeat warm-up without duplicates.

        await warmUpAlerts(alerts);

        assert.equal(
            await redisClient.hLen(keys.data),
            3
        );

        assert.equal(
            await redisClient.zCard(keys.above),
            2
        );

        assert.equal(
            await redisClient.zCard(keys.below),
            1
        );

        console.log("PASS: Repeated warm-up");

        // Test 3: Trigger one of the loaded alerts.

        await matchPrice({
            symbol: SYMBOL,
            current_price: "195.00"
        });

        assert.equal(
            await redisClient.xLen(
                process.env.NOTIFICATION_STREAM
            ),
            1
        );

        assert.equal(
            await redisClient.hLen(keys.data),
            2
        );

        console.log("PASS: Matching loaded alerts");

        // Test 4: Prevent loading a triggered alert again.

        const secondResult = await warmUpAlerts(alerts);

        assert.equal(secondResult.totalAlerts, 3);
        assert.equal(secondResult.storedAlerts, 2);
        assert.equal(secondResult.skippedAlerts, 1);

        assert.equal(
            Boolean(await redisClient.hExists(
                keys.data,
                "930001"
            )),
            false
        );

        assert.equal(
            await redisClient.hLen(keys.data),
            2
        );

        console.log("PASS: Triggered alert protection");

        // Test 5: Handle an empty database result.

        const emptyResult = await warmUpAlerts([]);

        assert.equal(emptyResult.totalAlerts, 0);
        assert.equal(emptyResult.storedAlerts, 0);
        assert.equal(emptyResult.skippedAlerts, 0);

        console.log("PASS: Empty alert source");

        console.log("\n===== Warm-up Test Results =====");

        console.log("Total Tests: 5");
        console.log("Passed: 5");
        console.log("Failed: 0");

    } catch (error) {

        console.error("TEST FAILED:", error);

        process.exitCode = 1;

    } finally {

        if (redisClient.isOpen) {

            await redisClient.close();
        }
    }
}

runTests();

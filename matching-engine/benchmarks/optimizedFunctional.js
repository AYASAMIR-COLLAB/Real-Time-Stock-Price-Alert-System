const assert = require("node:assert/strict");
const { randomUUID } = require("node:crypto");

// Use the isolated benchmark database.
process.env.REDIS_URL = (process.env.BENCHMARK_REDIS_URL || "redis://127.0.0.1:6380");

const runId = randomUUID();

process.env.NOTIFICATION_STREAM =
    `benchmark.optimized.functional.${runId}`;

const { redisClient } = require("../src/redis");

const {
    storeAlert,
    getMatchingAlerts
} = require("../src/alertStore");

const { matchPrice } = require("../src/matcher");

const SYMBOL = `OPTTEST${runId.replace(/-/g, "").toUpperCase()}`;

const ABOVE_KEY = `alerts:${SYMBOL}:above`;
const BELOW_KEY = `alerts:${SYMBOL}:below`;
const DATA_KEY = `alerts:${SYMBOL}:data`;

const STREAM = process.env.NOTIFICATION_STREAM;

async function runTests() {

    try {

        await redisClient.connect();

        console.log("Connected to Benchmark Redis");

        const aboveAlert = {
            alert_id: 900101,
            user_id: 1,
            symbol: SYMBOL,
            target_price: "190.00",
            direction: "above"
        };

        const belowAlert = {
            alert_id: 900102,
            user_id: 2,
            symbol: SYMBOL,
            target_price: "180.00",
            direction: "below"
        };

        // Test 1: Store alerts.

        await storeAlert(aboveAlert);
        await storeAlert(belowAlert);

        assert.equal(
            await redisClient.zCard(ABOVE_KEY), 1
        );

        assert.equal(
            await redisClient.zCard(BELOW_KEY), 1
        );

        assert.equal(
            await redisClient.hLen(DATA_KEY), 2
        );

        console.log("PASS: Sorted Set storage");

        // Test 2: Duplicate alert storage.

        await storeAlert(aboveAlert);

        assert.equal(
            await redisClient.zCard(ABOVE_KEY), 1
        );

        assert.equal(
            await redisClient.hLen(DATA_KEY), 2
        );

        console.log("PASS: Duplicate alert storage");

        // Test 3: No matching alerts.

        const unmatched = await getMatchingAlerts(
            SYMBOL, "185.00"
        );

        assert.equal(unmatched.length, 0);

        await matchPrice({
            symbol: SYMBOL,
            current_price: "185.00"
        });

        assert.equal(
            await redisClient.xLen(STREAM), 0
        );

        console.log("PASS: No matching alerts");

        // Test 4: Above matching at equality.

        await matchPrice({
            symbol: SYMBOL,
            current_price: "190.00"
        });

        assert.equal(
            await redisClient.zCard(ABOVE_KEY), 0
        );

        assert.equal(
            await redisClient.zCard(BELOW_KEY), 1
        );

        assert.equal(
            await redisClient.hLen(DATA_KEY), 1
        );

        assert.equal(
            await redisClient.xLen(STREAM), 1
        );

        console.log("PASS: Above matching");

        // Test 5: Below matching at equality.

        await matchPrice({
            symbol: SYMBOL,
            current_price: "180.00"
        });

        assert.equal(
            await redisClient.zCard(BELOW_KEY), 0
        );

        assert.equal(
            await redisClient.hLen(DATA_KEY), 0
        );

        assert.equal(
            await redisClient.xLen(STREAM), 2
        );

        console.log("PASS: Below matching");

        // Test 6: Duplicate price updates.

        await matchPrice({
            symbol: SYMBOL,
            current_price: "190.00"
        });

        await matchPrice({
            symbol: SYMBOL,
            current_price: "180.00"
        });

        assert.equal(
            await redisClient.xLen(STREAM), 2
        );

        console.log("PASS: Duplicate price updates");

        // Test 7: Verify published event data.

        const messages = await redisClient.xRange(
            STREAM, "-", "+"
        );

        const events = messages.map(
            item => JSON.parse(item.message.event)
        );

        assert.equal(
            events[0].event_type, "alert.triggered"
        );

        assert.equal(
            events[0].data.alert_id, 900101
        );

        assert.equal(
            events[0].data.current_price, "190.00"
        );

        assert.equal(
            events[1].event_type, "alert.triggered"
        );

        assert.equal(
            events[1].data.alert_id, 900102
        );

        assert.equal(
            events[1].data.current_price, "180.00"
        );

        console.log("PASS: Trigger event validation");

        console.log("\n===== Functional Test Results =====");
        console.log("Total Tests: 7");
        console.log("Passed: 7");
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

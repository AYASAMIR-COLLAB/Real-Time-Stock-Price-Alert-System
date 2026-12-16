const assert = require("node:assert/strict");
const { randomUUID } = require("node:crypto");

process.env.REDIS_URL = (process.env.BENCHMARK_REDIS_URL || "redis://127.0.0.1:6380");

const runId = randomUUID();

process.env.NOTIFICATION_STREAM =
    `benchmark.reliability.${runId}`;

const { redisClient } = require("../src/redis");

const {
    getKeys,
    storeAlert
} = require("../src/alertStore");

const { matchPrice } = require("../src/matcher");

const {
    publishTriggeredAlert
} = require("../src/triggerPublisher");

const SYMBOL =
    `RELTEST${runId.replace(/-/g, "").toUpperCase()}`;

const STREAM = process.env.NOTIFICATION_STREAM;

const keys = getKeys(SYMBOL);

function createAlert(id, targetPrice = "190.00") {

    return {
        alert_id: id,
        user_id: 1,
        symbol: SYMBOL,
        target_price: targetPrice,
        direction: "above"
    };
}

async function runTests() {

    try {

        await redisClient.connect();

        console.log("Connected to Benchmark Redis");

        const alert = createAlert(910001);

        // Test 1: Atomic trigger publishing

        await storeAlert(alert);

        await matchPrice({
            symbol: SYMBOL,
            current_price: "190.00"
        });

        assert.equal(
            await redisClient.xLen(STREAM),
            1
        );

        assert.equal(
            Boolean(await redisClient.hExists(
                keys.data,
                "910001"
            )),
            false
        );

        assert.equal(
            await redisClient.zScore(
                keys.above,
                "910001"
            ),
            null
        );

        assert.equal(
            Boolean(await redisClient.sIsMember(
                keys.triggered,
                "910001"
            )),
            true
        );

        console.log("PASS: Atomic trigger publishing");

        // Test 2: Duplicate alert replay

        for (let i = 0; i < 10; i++) {

            const stored = await storeAlert(alert);

            assert.equal(stored, false);
        }

        assert.equal(
            await redisClient.hLen(keys.data),
            0
        );

        assert.equal(
            await redisClient.zCard(keys.above),
            0
        );

        console.log("PASS: Duplicate alert replay");

        // Test 3: Duplicate price replay

        for (let i = 0; i < 10; i++) {

            await matchPrice({
                symbol: SYMBOL,
                current_price: "195.00"
            });
        }

        assert.equal(
            await redisClient.xLen(STREAM),
            1
        );

        console.log("PASS: Duplicate price replay");

        // Test 4: Concurrent trigger requests

        const concurrentAlert = createAlert(910002);

        await storeAlert(concurrentAlert);

        const results = await Promise.all(

            Array.from(
                { length: 10 },
                () => publishTriggeredAlert(
                    concurrentAlert,
                    "195.00"
                )
            )
        );

        const successfulTriggers =
            results.filter(Boolean);

        assert.equal(
            successfulTriggers.length,
            1
        );

        assert.equal(
            await redisClient.xLen(STREAM),
            2
        );

        assert.equal(
            await redisClient.hLen(keys.data),
            0
        );

        assert.equal(
            Boolean(await redisClient.sIsMember(
                keys.triggered,
                "910002"
            )),
            true
        );

        console.log("PASS: Concurrent trigger requests");

        // Test 5: Stale alert protection

        const oldAlert = createAlert(
            910003,
            "190.00"
        );

        const updatedAlert = createAlert(
            910003,
            "210.00"
        );

        await storeAlert(oldAlert);

        await storeAlert(updatedAlert);

        const staleResult = await publishTriggeredAlert(
            oldAlert,
            "195.00"
        );

        assert.equal(staleResult, null);

        assert.equal(
            await redisClient.xLen(STREAM),
            2
        );

        assert.equal(
            await redisClient.zScore(
                keys.above,
                "910003"
            ),
            210
        );

        await matchPrice({
            symbol: SYMBOL,
            current_price: "210.00"
        });

        assert.equal(
            await redisClient.xLen(STREAM),
            3
        );

        console.log("PASS: Stale alert protection");

        // Test 6: Error protection

        const errorAlert = createAlert(910004);

        await storeAlert(errorAlert);

        const INVALID_STREAM = `${STREAM}:invalid`;

        await redisClient.set(
            INVALID_STREAM,
            "Invalid stream type"
        );

        process.env.NOTIFICATION_STREAM =
            INVALID_STREAM;

        try {

            await assert.rejects(

                () => publishTriggeredAlert(
                    errorAlert,
                    "195.00"
                ),

                /Unexpected Redis key type/
            );

        } finally {

            process.env.NOTIFICATION_STREAM = STREAM;
        }

        assert.equal(
            Boolean(await redisClient.hExists(
                keys.data,
                "910004"
            )),
            true
        );

        assert.equal(
            await redisClient.zScore(
                keys.above,
                "910004"
            ),
            190
        );

        assert.equal(
            Boolean(await redisClient.sIsMember(
                keys.triggered,
                "910004"
            )),
            false
        );

        assert.equal(
            await redisClient.xLen(STREAM),
            3
        );

        // Retry after correcting the error

        await matchPrice({
            symbol: SYMBOL,
            current_price: "195.00"
        });

        assert.equal(
            await redisClient.xLen(STREAM),
            4
        );

        console.log("PASS: Error protection and retry");

        // Final validation

        const messages = await redisClient.xRange(
            STREAM,
            "-",
            "+"
        );

        const events = messages.map(
            message => JSON.parse(message.message.event)
        );

        const uniqueAlertIds = new Set(
            events.map(event => event.data.alert_id)
        );

        assert.equal(events.length, 4);

        assert.equal(uniqueAlertIds.size, 4);

        assert.equal(
            await redisClient.sCard(keys.triggered),
            4
        );

        assert.equal(
            await redisClient.hLen(keys.data),
            0
        );

        assert.equal(
            await redisClient.zCard(keys.above),
            0
        );

        console.log("\n===== Reliability Test Results =====");

        console.log("Total Tests: 6");
        console.log("Passed: 6");
        console.log("Failed: 0");

        console.log(`Published Events: ${events.length}`);

        console.log(
            `Unique Triggered Alerts: ${uniqueAlertIds.size}`
        );

        console.log(
            `Remaining Active Alerts: ${await redisClient.hLen(keys.data)}`
        );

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

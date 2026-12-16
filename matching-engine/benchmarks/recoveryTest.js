const assert = require("node:assert/strict");
const { randomUUID } = require("node:crypto");

process.env.REDIS_URL = (process.env.BENCHMARK_REDIS_URL || "redis://127.0.0.1:6380");

const runId = randomUUID();

process.env.NOTIFICATION_STREAM =
    `benchmark.recovery.notifications.${runId}`;

const { redisClient } = require("../src/redis");

const {
    getKeys,
    storeAlert
} = require("../src/alertStore");

const { matchPrice } = require("../src/matcher");

const {
    recoverPendingMessages
} = require("../src/streamRecovery");

const SYMBOL =
    `RECTEST${runId.replace(/-/g, "").toUpperCase()}`;

const NOTIFICATION_STREAM =
    process.env.NOTIFICATION_STREAM;

const OLD_CONSUMER = "old-consumer";
const NEW_CONSUMER = "recovery-consumer";

const keys = getKeys(SYMBOL);

let recoveryReader;

function createEvent(eventType, data) {

    return {
        event_id: randomUUID(),
        event_type: eventType,
        occurred_at: new Date().toISOString(),
        version: 1,
        data
    };
}

function createAlert(id) {

    return {
        alert_id: id,
        user_id: 1,
        symbol: SYMBOL,
        target_price: "190.00",
        direction: "above"
    };
}

function createPrice(price = "195.00") {

    return {
        symbol: SYMBOL,
        current_price: price
    };
}

async function getPendingCount(stream, group) {

    const groups = await redisClient.xInfoGroups(stream);

    const groupInfo = groups.find(
        item => item.name === group
    );

    assert.ok(groupInfo, "Consumer group not found");

    return Number(groupInfo.pending);
}

async function preparePending(
    testName,
    events,
    beforeDisconnect
) {

    const stream =
        `benchmark.recovery.${testName}.${runId}`;

    const group =
        `recovery-${testName}-group`;

    await redisClient.xGroupCreate(
        stream,
        group,
        "0",
        { MKSTREAM: true }
    );

    for (const event of events) {

        await redisClient.xAdd(
            stream,
            "*",
            {
                event: JSON.stringify(event)
            }
        );
    }

    const oldReader = redisClient.duplicate();

    oldReader.on("error", error => {
        console.error("Old Consumer Error:", error.message);
    });

    try {

        await oldReader.connect();

        const result = await oldReader.xReadGroup(
            group,
            OLD_CONSUMER,
            [
                {
                    key: stream,
                    id: ">"
                }
            ],
            {
                COUNT: events.length
            }
        );

        assert.ok(result);

        assert.equal(
            result[0].messages.length,
            events.length
        );

        assert.equal(
            await getPendingCount(stream, group),
            events.length
        );

        if (beforeDisconnect) {

            await beforeDisconnect();
        }

        // Intentionally do not acknowledge messages.

    } finally {

        if (oldReader.isOpen) {

            await oldReader.close();
        }
    }

    console.log(
        `Simulated consumer failure: ${events.length} pending event(s)`
    );

    return {
        stream,
        group
    };
}

async function recover(test, handler) {

    return recoverPendingMessages({

        reader: recoveryReader,

        stream: test.stream,

        group: test.group,

        consumer: NEW_CONSUMER,

        handler
    });
}

async function runTests() {

    try {

        await redisClient.connect();

        recoveryReader = redisClient.duplicate();

        recoveryReader.on("error", error => {
            console.error("Recovery Reader Error:", error.message);
        });

        await recoveryReader.connect();

        console.log("Connected to Benchmark Redis");

        // Test 1: Recover an alert.created event.

        const alert = createAlert(920001);

        const alertTest = await preparePending(
            "alerts",
            [
                createEvent("alert.created", alert)
            ]
        );

        assert.equal(
            await redisClient.hLen(keys.data),
            0
        );

        const alertRecovered = await recover(
            alertTest,
            async event => {

                assert.equal(
                    event.event_type,
                    "alert.created"
                );

                await storeAlert(event.data);
            }
        );

        assert.equal(alertRecovered, true);

        assert.equal(
            await redisClient.hLen(keys.data),
            1
        );

        assert.equal(
            await redisClient.zCard(keys.above),
            1
        );

        assert.equal(
            await getPendingCount(
                alertTest.stream,
                alertTest.group
            ),
            0
        );

        console.log("PASS: Alert event recovery");

        // Test 2: Recover a price.updated event.

        const priceTest = await preparePending(
            "prices",
            [
                createEvent(
                    "price.updated",
                    createPrice()
                )
            ]
        );

        assert.equal(
            await redisClient.xLen(NOTIFICATION_STREAM),
            0
        );

        const priceRecovered = await recover(
            priceTest,
            async event => {

                assert.equal(
                    event.event_type,
                    "price.updated"
                );

                await matchPrice(event.data);
            }
        );

        assert.equal(priceRecovered, true);

        assert.equal(
            await redisClient.xLen(NOTIFICATION_STREAM),
            1
        );

        assert.equal(
            await redisClient.hLen(keys.data),
            0
        );

        assert.equal(
            await getPendingCount(
                priceTest.stream,
                priceTest.group
            ),
            0
        );

        console.log("PASS: Price event recovery");

        // Test 3: Recover an already processed event.

        const processedAlert = createAlert(920002);

        await storeAlert(processedAlert);

        const processedPrice = createPrice();

        const processedTest = await preparePending(
            "processed",
            [
                createEvent(
                    "price.updated",
                    processedPrice
                )
            ],
            async () => {

                // Process the event before disconnecting,
                // but deliberately omit XACK.

                await matchPrice(processedPrice);
            }
        );

        assert.equal(
            await redisClient.xLen(NOTIFICATION_STREAM),
            2
        );

        const processedRecovered = await recover(
            processedTest,
            async event => {

                await matchPrice(event.data);
            }
        );

        assert.equal(processedRecovered, true);

        assert.equal(
            await redisClient.xLen(NOTIFICATION_STREAM),
            2
        );

        assert.equal(
            await getPendingCount(
                processedTest.stream,
                processedTest.group
            ),
            0
        );

        console.log(
            "PASS: Recovery without duplicate triggering"
        );

        // Test 4: Recover multiple batches in order.

        const batchEvents = Array.from(
            { length: 25 },
            (_, index) => createEvent(
                "price.updated",
                {
                    ...createPrice("185.00"),
                    sequence: index + 1
                }
            )
        );

        const batchTest = await preparePending(
            "batch",
            batchEvents
        );

        const recoveredSequences = [];

        const batchRecovered = await recover(
            batchTest,
            async event => {

                await matchPrice(event.data);

                recoveredSequences.push(
                    event.data.sequence
                );
            }
        );

        assert.equal(batchRecovered, true);

        assert.equal(recoveredSequences.length, 25);

        assert.deepEqual(
            recoveredSequences,
            Array.from(
                { length: 25 },
                (_, index) => index + 1
            )
        );

        assert.equal(
            await getPendingCount(
                batchTest.stream,
                batchTest.group
            ),
            0
        );

        console.log(
            "PASS: Batch recovery and message ordering"
        );

        // Test 5: Retry failed pending messages.

        const retryTest = await preparePending(
            "retry",
            [
                createEvent(
                    "alert.created",
                    createAlert(920003)
                ),
                createEvent(
                    "alert.created",
                    createAlert(920004)
                )
            ]
        );

        let attempts = 0;

        const processedIds = [];

        const retryHandler = async event => {

            attempts++;

            if (attempts === 1) {

                throw new Error(
                    "Simulated processing failure"
                );
            }

            await storeAlert(event.data);

            processedIds.push(
                event.data.alert_id
            );
        };

        const firstRecovery = await recover(
            retryTest,
            retryHandler
        );

        assert.equal(firstRecovery, false);

        assert.equal(
            await getPendingCount(
                retryTest.stream,
                retryTest.group
            ),
            2
        );

        assert.equal(processedIds.length, 0);

        const secondRecovery = await recover(
            retryTest,
            retryHandler
        );

        assert.equal(secondRecovery, true);

        assert.equal(attempts, 3);

        assert.deepEqual(
            processedIds,
            [920003, 920004]
        );

        assert.equal(
            await getPendingCount(
                retryTest.stream,
                retryTest.group
            ),
            0
        );

        console.log(
            "PASS: Failed message retry"
        );

        // Final validation.

        const tests = [
            alertTest,
            priceTest,
            processedTest,
            batchTest,
            retryTest
        ];

        let remainingPending = 0;

        for (const test of tests) {

            remainingPending +=
                await getPendingCount(
                    test.stream,
                    test.group
                );
        }

        const messages = await redisClient.xRange(
            NOTIFICATION_STREAM,
            "-",
            "+"
        );

        const triggeredEvents = messages.map(
            item => JSON.parse(item.message.event)
        );

        const uniqueAlertIds = new Set(
            triggeredEvents.map(
                event => event.data.alert_id
            )
        );

        assert.equal(remainingPending, 0);

        assert.equal(triggeredEvents.length, 2);

        assert.equal(uniqueAlertIds.size, 2);

        assert.equal(
            await redisClient.hLen(keys.data),
            2
        );

        console.log("\n===== Recovery Test Results =====");

        console.log("Total Tests: 5");
        console.log("Passed: 5");
        console.log("Failed: 0");

        console.log("Recovered Events: 30");

        console.log(
            `Remaining Pending Events: ${remainingPending}`
        );

        console.log(
            `Published Trigger Events: ${triggeredEvents.length}`
        );

        console.log(
            `Duplicate Trigger Events: ${triggeredEvents.length - uniqueAlertIds.size}`
        );

        console.log(
            `Remaining Active Alerts: ${await redisClient.hLen(keys.data)}`
        );

    } catch (error) {

        console.error("TEST FAILED:", error);

        process.exitCode = 1;

    } finally {

        if (recoveryReader?.isOpen) {

            await recoveryReader.close();
        }

        if (redisClient.isOpen) {

            await redisClient.close();
        }
    }
}

runTests();

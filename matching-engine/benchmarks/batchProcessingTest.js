const assert = require("node:assert/strict");
const { randomUUID } = require("node:crypto");

process.env.REDIS_URL = (process.env.BENCHMARK_REDIS_URL || "redis://127.0.0.1:6380");

const runId = randomUUID();

process.env.NOTIFICATION_STREAM =
    `benchmark.batch.notifications.${runId}`;

const { redisClient } = require("../src/redis");

const {
    processBatch,
    recoverPendingMessages
} = require("../src/streamRecovery");

const { storeAlert } = require("../src/alertStore");

const { matchPrice } = require("../src/matcher");

const SYMBOL =
    `BATCHTEST${runId.replace(/-/g, "").toUpperCase()}`;

const notificationStream =
    process.env.NOTIFICATION_STREAM;

let reader;

function createEvent(sequence, price = "195.00") {

    return {
        event_id: randomUUID(),
        event_type: "price.updated",
        occurred_at: new Date().toISOString(),
        version: 1,
        data: {
            symbol: SYMBOL,
            current_price: price,
            sequence
        }
    };
}

async function getPendingCount(stream, group) {

    const groups = await redisClient.xInfoGroups(stream);

    const info = groups.find(
        item => item.name === group
    );

    assert.ok(info);

    return Number(info.pending);
}

async function prepareBatch(name, events) {

    const stream =
        `benchmark.batch.${name}.${runId}`;

    const group = `batch-${name}-group`;

    await redisClient.xGroupCreate(
        stream,
        group,
        "0",
        { MKSTREAM: true }
    );

    await Promise.all(
        events.map(event =>

            redisClient.xAdd(
                stream,
                "*",
                {
                    event: JSON.stringify(event)
                }
            )
        )
    );

    const result = await reader.xReadGroup(
        group,
        "original-consumer",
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

    const messages = result[0].messages;

    assert.equal(
        messages.length,
        events.length
    );

    assert.equal(
        await getPendingCount(stream, group),
        events.length
    );

    return {
        stream,
        group,
        messages
    };
}

async function runTests() {

    try {

        await redisClient.connect();

        reader = redisClient.duplicate();

        reader.on("error", error => {

            console.error(
                "Reader Error:",
                error.message
            );
        });

        await reader.connect();

        console.log(
            "Connected to Benchmark Redis"
        );

        // Test 1: Process a complete batch.

        const events = Array.from(
            { length: 250 },
            (_, index) => createEvent(index + 1)
        );

        const completeBatch = await prepareBatch(
            "complete",
            events
        );

        const sequences = [];

        const completeResult = await processBatch(
            completeBatch.stream,
            completeBatch.group,
            completeBatch.messages,
            async event => {

                sequences.push(
                    event.data.sequence
                );
            }
        );

        assert.equal(
            completeResult.success,
            true
        );

        assert.equal(
            completeResult.processedCount,
            250
        );

        assert.equal(
            await getPendingCount(
                completeBatch.stream,
                completeBatch.group
            ),
            0
        );

        assert.deepEqual(
            sequences,
            Array.from(
                { length: 250 },
                (_, index) => index + 1
            )
        );

        console.log(
            "PASS: Successful batch processing"
        );

        // Prepare real alerts for matching.

        await storeAlert({
            alert_id: 940001,
            user_id: 1,
            symbol: SYMBOL,
            target_price: "195.00",
            direction: "above"
        });

        await storeAlert({
            alert_id: 940002,
            user_id: 1,
            symbol: SYMBOL,
            target_price: "196.00",
            direction: "above"
        });

        // Test 2: Fail in the middle of a batch.

        const failedBatch = await prepareBatch(
            "failure",
            [
                createEvent(1, "195.00"),
                createEvent(2, "185.00"),
                createEvent(3, "196.00"),
                createEvent(4, "197.00"),
                createEvent(5, "198.00")
            ]
        );

        const processed = [];

        const failedResult = await processBatch(
            failedBatch.stream,
            failedBatch.group,
            failedBatch.messages,
            async event => {

                if (event.data.sequence === 3) {

                    throw new Error(
                        "Simulated middle-batch failure"
                    );
                }

                await matchPrice(event.data);

                processed.push(
                    event.data.sequence
                );
            }
        );

        assert.equal(
            failedResult.success,
            false
        );

        assert.equal(
            failedResult.processedCount,
            2
        );

        assert.deepEqual(
            processed,
            [1, 2]
        );

        console.log(
            "PASS: Partial batch failure"
        );

        // Test 3: Preserve failed and unread messages.

        const pendingAfterFailure =
            await getPendingCount(
                failedBatch.stream,
                failedBatch.group
            );

        assert.equal(
            pendingAfterFailure,
            3
        );

        assert.equal(
            await redisClient.xLen(
                notificationStream
            ),
            1
        );

        console.log(
            "PASS: Pending message preservation"
        );

        // Test 4: Recover remaining messages in order.

        const recovered = [];

        const recoveryResult =
            await recoverPendingMessages({

                reader,

                stream: failedBatch.stream,

                group: failedBatch.group,

                consumer: "recovery-consumer",

                handler: async event => {

                    await matchPrice(event.data);

                    recovered.push(
                        event.data.sequence
                    );
                }
            });

        assert.equal(
            recoveryResult,
            true
        );

        assert.deepEqual(
            recovered,
            [3, 4, 5]
        );

        assert.equal(
            await getPendingCount(
                failedBatch.stream,
                failedBatch.group
            ),
            0
        );

        console.log(
            "PASS: Recovery ordering"
        );

        // Test 5: Replay without duplicate triggers.

        await matchPrice(
            createEvent(3, "196.00").data
        );

        await matchPrice(
            createEvent(4, "197.00").data
        );

        const notifications =
            await redisClient.xRange(
                notificationStream,
                "-",
                "+"
            );

        const triggeredIds = notifications.map(
            message => JSON.parse(
                message.message.event
            ).data.alert_id
        );

        assert.equal(
            notifications.length,
            2
        );

        assert.equal(
            new Set(triggeredIds).size,
            2
        );

        assert.deepEqual(
            triggeredIds,
            [940001, 940002]
        );

        console.log(
            "PASS: Duplicate trigger protection"
        );

        console.log(
            "\n===== Batch Processing Test Results ====="
        );

        console.log("Total Tests: 5");
        console.log("Passed: 5");
        console.log("Failed: 0");

        console.log(
            `Complete Batch Size: ${sequences.length}`
        );

        console.log(
            `Processed Before Failure: ${processed.length}`
        );

        console.log(
            `Pending After Failure: ${pendingAfterFailure}`
        );

        console.log(
            `Recovered Messages: ${recovered.length}`
        );

        console.log(
            "Remaining Pending Messages: 0"
        );

        console.log(
            `Published Trigger Events: ${notifications.length}`
        );

        console.log(
            `Duplicate Trigger Events: ${
                notifications.length -
                new Set(triggeredIds).size
            }`
        );

    } catch (error) {

        console.error(
            "TEST FAILED:",
            error
        );

        process.exitCode = 1;

    } finally {

        if (reader?.isOpen) {

            await reader.close();
        }

        if (redisClient.isOpen) {

            await redisClient.close();
        }
    }
}

runTests();

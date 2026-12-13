const assert = require("node:assert/strict");
const { randomUUID } = require("node:crypto");

process.env.REDIS_URL =
    (process.env.BENCHMARK_REDIS_URL || "redis://127.0.0.1:6380");

const runId = randomUUID();

process.env.NOTIFICATION_STREAM =
    `benchmark.fastbatch.notifications.${runId}`;

const { redisClient } = require("../src/redis");

const {
    findUnmatchedPrefix
} = require("../src/priceBatch");

const {
    processBatch,
    recoverPendingMessages
} = require("../src/streamRecovery");

const {
    storeAlert,
    getKeys
} = require("../src/alertStore");

const { matchPrice } = require("../src/matcher");

const stream = `benchmark.fastbatch.${runId}`;
const group = "fastbatch-group";

const symbol =
    `FASTTEST${runId.replace(/-/g, "").toUpperCase()}`;

const badSymbol = `${symbol}BAD`;

let reader;

function createEvent(price, stock = symbol) {

    return {
        event_id: randomUUID(),
        event_type: "price.updated",
        occurred_at: new Date().toISOString(),
        version: 1,
        data: {
            symbol: stock,
            current_price: price
        }
    };
}

async function pendingCount() {

    const groups =
        await redisClient.xInfoGroups(stream);

    return Number(
        groups.find(item => item.name === group).pending
    );
}

async function runTests() {

    try {

        await redisClient.connect();

        reader = redisClient.duplicate();

        reader.on("error", console.error);

        await reader.connect();

        await redisClient.xGroupCreate(
            stream,
            group,
            "0",
            { MKSTREAM: true }
        );

        await storeAlert({
            alert_id: 950001,
            user_id: 1,
            symbol,
            target_price: "195.00",
            direction: "above"
        });

        await storeAlert({
            alert_id: 950002,
            user_id: 1,
            symbol,
            target_price: "180.00",
            direction: "below"
        });

        const events = [

            ...Array.from(
                { length: 70 },
                () => createEvent("185.00")
            ),

            createEvent("195.00"),

            createEvent("185.00"),

            createEvent("180.00"),

            createEvent("190.00", badSymbol),

            createEvent("190.00")
        ];

        // Introduce a wrong Redis key type.

        await redisClient.set(
            getKeys(badSymbol).data,
            "invalid-hash-type"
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
            [{ key: stream, id: ">" }],
            { COUNT: events.length }
        );

        const messages = result[0].messages;

        assert.equal(messages.length, 75);

        // Test 1: Check the bounded prefix.

        assert.equal(
            await findUnmatchedPrefix(messages, 0),
            64
        );

        console.log("PASS: Bounded batch query");

        // Test 2: Stop at the first matching event.

        assert.equal(
            await findUnmatchedPrefix(messages, 64),
            6
        );

        assert.equal(
            await findUnmatchedPrefix(messages, 70),
            0
        );

        console.log("PASS: Matching boundary detection");

        // Test 3: Process mixed matching prices.

        const handledPrices = [];

        const batch = await processBatch(
            stream,
            group,
            messages,
            async event => {

                await matchPrice(event.data);

                handledPrices.push(
                    event.data.current_price
                );
            },
            findUnmatchedPrefix
        );

        assert.deepEqual(
            handledPrices,
            ["195.00", "180.00"]
        );

        const notifications =
            await redisClient.xRange(
                process.env.NOTIFICATION_STREAM,
                "-",
                "+"
            );

        assert.deepEqual(
            notifications.map(message =>
                JSON.parse(
                    message.message.event
                ).data.alert_id
            ),
            [950001, 950002]
        );

        console.log("PASS: Mixed price matching");

        // Test 4: Preserve messages after failure.

        assert.equal(batch.success, false);

        assert.equal(batch.processedCount, 73);

        assert.equal(await pendingCount(), 2);

        console.log("PASS: Failure isolation");

        // Test 5: Recover remaining messages.

        await redisClient.del(
            getKeys(badSymbol).data
        );

        const recovered =
            await recoverPendingMessages({

                reader,
                stream,
                group,
                consumer: "recovery-consumer",

                handler: async event => {

                    await matchPrice(event.data);
                }
            });

        assert.equal(recovered, true);

        assert.equal(await pendingCount(), 0);

        assert.equal(
            await redisClient.xLen(
                process.env.NOTIFICATION_STREAM
            ),
            2
        );

        console.log("PASS: Recovery without duplicate triggers");

        console.log(
            "\n===== Fast Batch Test Results ====="
        );

        console.log("Total Tests: 5");
        console.log("Passed: 5");
        console.log("Failed: 0");
        console.log("Total Price Events: 75");
        console.log("Processed Before Failure: 73");
        console.log("Recovered Events: 2");
        console.log("Remaining Pending Events: 0");
        console.log("Published Trigger Events: 2");
        console.log("Duplicate Trigger Events: 0");

    } catch (error) {

        console.error("TEST FAILED:", error);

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

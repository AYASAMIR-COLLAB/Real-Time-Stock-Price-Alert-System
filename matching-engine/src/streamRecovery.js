const { redisClient } = require("./redis");

const { setTimeout: sleep } =
    require("node:timers/promises");

const BATCH_SIZE = 10;
const BLOCK_TIME = 5000;
const RETRY_DELAY = 1000;

// Only one active consumer per group is supported.
const MIN_IDLE_TIME = 0;

async function createConsumerGroup(
    stream,
    group,
    startId
) {

    try {

        await redisClient.xGroupCreate(
            stream,
            group,
            startId,
            { MKSTREAM: true }
        );

        console.log(
            `Consumer Group created: ${group}`
        );

    } catch (error) {

        if (!error.message.includes("BUSYGROUP")) {
            throw error;
        }

        console.log(
            `Consumer Group already exists: ${group}`
        );
    }
}

async function processMessage(
    stream,
    group,
    message,
    handler
) {

    try {

        const event = JSON.parse(
            message.message.event
        );

        await handler(event);

        await redisClient.xAck(
            stream,
            group,
            message.id
        );

        console.log(
            `Event acknowledged: ${message.id}`
        );

        return true;

    } catch (error) {

        console.error(
            `Processing Error [${group}] [${message.id}]:`,
            error.message
        );

        return false;
    }
}

async function recoverPendingMessages({
    reader,
    stream,
    group,
    consumer,
    handler
}) {

    let cursor = "0-0";
    let recoveredCount = 0;

    do {

        const result = await reader.xAutoClaim(
            stream,
            group,
            consumer,
            MIN_IDLE_TIME,
            cursor,
            { COUNT: BATCH_SIZE }
        );

        cursor = result.nextId;

        for (const deletedId of
            result.deletedMessages || []) {

            console.error(
                `Pending message no longer exists: ${deletedId}`
            );
        }

        for (const message of result.messages) {

            if (!message) {
                continue;
            }

            console.log(
                `Recovering pending event: ${message.id}`
            );

            const success = await processMessage(
                stream,
                group,
                message,
                handler
            );

            if (!success) {

                return false;
            }

            recoveredCount++;
        }

    } while (cursor !== "0-0");

    console.log(
        `[${group}] Recovered pending messages: ${recoveredCount}`
    );

    return true;
}

async function runStreamConsumer({
    reader,
    stream,
    group,
    consumer,
    startId,
    handler
}) {

    await createConsumerGroup(
        stream,
        group,
        startId
    );

    let recoveryRequired = true;

    while (true) {

        if (recoveryRequired) {

            const recovered =
                await recoverPendingMessages({
                    reader,
                    stream,
                    group,
                    consumer,
                    handler
                });

            if (!recovered) {

                await sleep(RETRY_DELAY);

                continue;
            }

            recoveryRequired = false;

            console.log(
                `Waiting for new events: ${stream}`
            );
        }

        const result = await reader.xReadGroup(
            group,
            consumer,
            [
                {
                    key: stream,
                    id: ">"
                }
            ],
            {
                COUNT: BATCH_SIZE,
                BLOCK: BLOCK_TIME
            }
        );

        if (!result) {
            continue;
        }

        for (const streamData of result) {

            for (const message of streamData.messages) {

                const success = await processMessage(
                    stream,
                    group,
                    message,
                    handler
                );

                if (!success) {

                    recoveryRequired = true;

                    break;
                }
            }

            if (recoveryRequired) {
                break;
            }
        }

        if (recoveryRequired) {

            await sleep(RETRY_DELAY);
        }
    }
}

module.exports = {
    recoverPendingMessages,
    runStreamConsumer
};

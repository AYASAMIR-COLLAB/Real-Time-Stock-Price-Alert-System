const { redisClient } = require("./redis");

const { setTimeout: sleep } =
    require("node:timers/promises");

const BATCH_SIZE = 250;
const RECOVERY_BATCH_SIZE = 10;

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

async function processBatch(
    stream,
    group,
    messages,
    handler
) {

    const acknowledgedIds = [];

    let success = true;

    for (const message of messages) {

        try {

            const event = JSON.parse(
                message.message.event
            );

            await handler(event);

            acknowledgedIds.push(message.id);

        } catch (error) {

            console.error(
                `Processing Error [${group}] [${message?.id}]:`,
                error.message
            );

            success = false;

            break;
        }
    }

    if (acknowledgedIds.length > 0) {

        try {

            const acknowledged =
                await redisClient.xAck(
                    stream,
                    group,
                    acknowledgedIds
                );

            if (
                Number(acknowledged) !==
                acknowledgedIds.length
            ) {

                console.error(
                    `Unexpected acknowledgement count [${group}]`
                );

                success = false;
            }

        } catch (error) {

            console.error(
                `Acknowledgement Error [${group}]:`,
                error.message
            );

            success = false;
        }
    }

    return {
        success,
        processedCount: acknowledgedIds.length
    };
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
            { COUNT: RECOVERY_BATCH_SIZE }
        );

        cursor = result.nextId;

        for (const deletedId of
            result.deletedMessages || []) {

            console.error(
                `Pending message no longer exists: ${deletedId}`
            );
        }

        const messages = result.messages.filter(
            message => message !== null
        );

        const batchResult = await processBatch(
            stream,
            group,
            messages,
            handler
        );

        if (!batchResult.success) {

            return false;
        }

        recoveredCount += batchResult.processedCount;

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

            const batchResult = await processBatch(
                stream,
                group,
                streamData.messages,
                handler
            );

            if (!batchResult.success) {

                recoveryRequired = true;

                break;
            }
        }

        if (recoveryRequired) {

            await sleep(RETRY_DELAY);
        }
    }
}

module.exports = {
    processBatch,
    recoverPendingMessages,
    runStreamConsumer
};

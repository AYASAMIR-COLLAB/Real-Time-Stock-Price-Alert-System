const {
    parseStreamEvent
} = require("./eventParser");

const { redisClient } = require("./redis");

const { setTimeout: sleep } =
    require("node:timers/promises");


const BATCH_SIZE = 250;
const RECOVERY_BATCH_SIZE = 10;

const BLOCK_TIME = 5000;
const RETRY_DELAY = 1000;

// Only one active consumer per group is supported.
const MIN_IDLE_TIME = 0;


// ========================================
// Consumer Group Creation
// ========================================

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


// ========================================
// Batch Processing
// ========================================

async function processBatch(
    stream,
    group,
    messages,
    handler,
    fastPrefix
) {

    const acknowledgedIds = [];

    let success = true;
    let index = 0;

    while (index < messages.length) {

        const message = messages[index];

        try {

            // Process consecutive unmatched prices
            // using the optimized fast path.

            if (fastPrefix) {

                const count = await fastPrefix(
                    messages,
                    index
                );

                if (
                    !Number.isInteger(count) ||
                    count < 0 ||
                    count > messages.length - index
                ) {

                    throw new Error(
                        "Invalid fast prefix result"
                    );
                }

                if (count > 0) {

                    for (
                        let i = index;
                        i < index + count;
                        i++
                    ) {

                        acknowledgedIds.push(
                            messages[i].id
                        );
                    }

                    index += count;

                    continue;
                }
            }


            // Process matching prices and alert events.

            const event = parseStreamEvent(message);

            await handler(event);

            acknowledgedIds.push(message.id);

            index++;

        } catch (error) {

            console.error(
                `Processing Error [${group}] [${message?.id}]:`,
                error.message
            );

            success = false;

            // Preserve the remaining pending messages.

            break;
        }
    }


    // Acknowledge only successfully processed messages.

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


// ========================================
// Pending Message Recovery
// ========================================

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
            {
                COUNT: RECOVERY_BATCH_SIZE
            }
        );

        cursor = result.nextId;


        // Report pending entries that no longer exist.

        for (const deletedId of
            result.deletedMessages || []) {

            console.error(
                `Pending message no longer exists: ${deletedId}`
            );
        }


        const messages = result.messages.filter(
            message => message !== null
        );


        // Pending events are processed sequentially
        // to preserve recovery ordering.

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


// ========================================
// Stream Consumer with Reconnection Recovery
// ========================================

async function runStreamConsumer({
    reader,
    stream,
    group,
    consumer,
    startId,
    handler,
    fastPrefix
}) {

    await createConsumerGroup(
        stream,
        group,
        startId
    );


    // Track connection interruptions.
    // Pending messages must be recovered whenever
    // either Redis connection reconnects.

    let generation = 0;

    let recoveredGeneration = -1;


    function handleReconnect() {

        generation++;

        console.warn(
            `[${group}] Redis connection interrupted; recovery required`
        );
    }


    reader.on(
        "reconnecting",
        handleReconnect
    );

    redisClient.on(
        "reconnecting",
        handleReconnect
    );


    try {

        while (true) {

            try {

                // A permanently closed client cannot
                // continue consuming Redis events.

                if (
                    !reader.isOpen ||
                    !redisClient.isOpen
                ) {

                    throw new Error(
                        "Redis client is closed"
                    );
                }


                // Allow Node Redis to reconnect before
                // issuing additional consumer commands.

                if (
                    !reader.isReady ||
                    !redisClient.isReady
                ) {

                    recoveredGeneration = -1;

                    await sleep(RETRY_DELAY);

                    continue;
                }


                // Recover pending events after startup,
                // processing failure or reconnection.

                if (
                    recoveredGeneration !== generation
                ) {

                    const currentGeneration =
                        generation;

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


                    recoveredGeneration =
                        currentGeneration;


                    // Another interruption occurred
                    // during pending message recovery.

                    if (
                        recoveredGeneration !== generation
                    ) {

                        continue;
                    }


                    console.log(
                        `Waiting for new events: ${stream}`
                    );
                }


                // Track the connection generation
                // before reading new events.

                const readGeneration = generation;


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


                // If reconnection occurred during reading,
                // recover pending messages before processing
                // additional new entries.

                if (readGeneration !== generation) {

                    continue;
                }


                if (!result) {

                    continue;
                }


                // Process messages using the existing
                // batch processing implementation.

                for (const streamData of result) {

                    const batchResult =
                        await processBatch(

                            stream,

                            group,

                            streamData.messages,

                            handler,

                            fastPrefix
                        );


                    if (!batchResult.success) {

                        recoveredGeneration = -1;

                        break;
                    }
                }


                if (
                    recoveredGeneration !== generation
                ) {

                    await sleep(RETRY_DELAY);
                }

            } catch (error) {

                console.error(
                    `Consumer Error [${group}]:`,
                    error.message
                );


                // Do not silently recreate a missing group
                // because its processing position may be lost.
                // Permanently closed clients must also fail
                // explicitly instead of retrying indefinitely.

                if (
                    !reader.isOpen ||
                    !redisClient.isOpen ||
                    error.message.includes("NOGROUP")
                ) {

                    throw error;
                }


                // Temporary Redis failures must not
                // terminate the consumer.

                recoveredGeneration = -1;

                await sleep(RETRY_DELAY);
            }
        }

    } finally {

        // Remove listeners if the consumer terminates.

        reader.removeListener(
            "reconnecting",
            handleReconnect
        );

        redisClient.removeListener(
            "reconnecting",
            handleReconnect
        );
    }
}


// ========================================
// Exports
// ========================================

module.exports = {

    createConsumerGroup,

    processBatch,

    recoverPendingMessages,

    runStreamConsumer
};

const { redisClient } = require("./redis");

const { performance } = require("node:perf_hooks");

const SCAN_COUNT = 500;
const DELETE_BATCH_SIZE = 100;

function isReconciliationEnabled() {

    const value =
        process.env.REDIS_RECONCILIATION_ENABLED || "false";

    if (value !== "true" && value !== "false") {

        throw new Error(
            "Invalid REDIS_RECONCILIATION_ENABLED value"
        );
    }

    return value === "true";
}


function isAlertIndexKey(key) {

    return /^alerts:[^:]+:(above|below|data)$/.test(key);
}


async function reconcileAlertIndexes() {

    const start = performance.now();

    let cursor = "0";
    let scannedKeys = 0;
    let removedKeys = 0;

    console.log(
        "Redis startup index reconciliation started"
    );

    do {

        const result = await redisClient.sendCommand([
            "SCAN",
            cursor,
            "MATCH",
            "alerts:*",
            "COUNT",
            String(SCAN_COUNT)
        ]);

        cursor = String(result[0]);

        const keys = result[1];

        scannedKeys += keys.length;

        const indexKeys = [
            ...new Set(
                keys.filter(isAlertIndexKey)
            )
        ];

        for (
            let i = 0;
            i < indexKeys.length;
            i += DELETE_BATCH_SIZE
        ) {

            const batch = indexKeys.slice(
                i,
                i + DELETE_BATCH_SIZE
            );

            const removed =
                await redisClient.sendCommand([
                    "UNLINK",
                    ...batch
                ]);

            removedKeys += Number(removed);
        }

    } while (cursor !== "0");

    const executionTime =
        performance.now() - start;

    console.log(
        "\n===== Index Reconciliation Results ====="
    );

    console.log(`Scanned Keys: ${scannedKeys}`);

    console.log(`Removed Index Keys: ${removedKeys}`);

    console.log(
        `Execution Time: ${executionTime.toFixed(2)} ms`
    );

    console.log(
        "Redis startup index reconciliation completed"
    );

    return {
        scannedKeys,
        removedKeys,
        executionTime
    };
}


module.exports = {
    isReconciliationEnabled,
    isAlertIndexKey,
    reconcileAlertIndexes
};

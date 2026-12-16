const { redisClient } = require("./redis");

const {
    checkPostgresConnection
} = require("./postgres");

const {
    getActiveAlerts
} = require("./alertRepository");

const {
    warmUpAlerts
} = require("./warmup");

const {
    createConsumerGroup
} = require("./streamRecovery");

const {
    isReconciliationEnabled,
    reconcileAlertIndexes
} = require("./indexReconciliation");

const { setTimeout: sleep } =
    require("node:timers/promises");

const { performance } =
    require("node:perf_hooks");


function isWarmupEnabled() {

    const value =
        process.env.POSTGRES_WARMUP_ENABLED || "false";

    if (value !== "true" && value !== "false") {

        throw new Error(
            "Invalid POSTGRES_WARMUP_ENABLED value"
        );
    }

    return value === "true";
}


async function prepareConsumerGroups() {

    await createConsumerGroup(
        process.env.ALERT_STREAM,
        process.env.ALERT_GROUP,
        "0"
    );

    await createConsumerGroup(
        process.env.PRICE_STREAM,
        process.env.PRICE_GROUP,
        "$"
    );

    console.log(
        "Startup consumer groups prepared"
    );
}


async function runStartupWarmup(pool) {

    if (!pool) {

        throw new Error(
            "PostgreSQL pool is required"
        );
    }

    console.log(
        "PostgreSQL startup warm-up enabled"
    );

    await prepareConsumerGroups();

    await checkPostgresConnection(pool);

    if (isReconciliationEnabled()) {

        // Verify the required database table
        // and columns before removing indexes.

        await pool.query(`
            SELECT
                id,
                user_id,
                symbol,
                target_price,
                direction,
                status
            FROM alerts
            LIMIT 0
        `);

        console.log(
            "PostgreSQL alert schema verified"
        );

        await reconcileAlertIndexes();

    } else {

        console.log(
            "Redis startup index reconciliation disabled"
        );
    }

    const result = await warmUpAlerts(
        getActiveAlerts(pool)
    );

    console.log(
        "PostgreSQL startup warm-up completed"
    );

    return result;
}


async function waitForAlertCatchup(
    timeoutMs = 30000
) {

    const start = performance.now();

    const stream = process.env.ALERT_STREAM;
    const group = process.env.ALERT_GROUP;

    console.log(
        "Waiting for initial alert catch-up"
    );

    while (
        performance.now() - start < timeoutMs
    ) {

        const groups =
            await redisClient.xInfoGroups(stream);

        const info = groups.find(
            item => item.name === group
        );

        if (
            info &&
            info.lag != null &&
            Number(info.lag) === 0 &&
            Number(info.pending) === 0
        ) {

            console.log(
                "Initial alert catch-up completed"
            );

            return;
        }

        await sleep(100);
    }

    throw new Error(
        "Initial alert catch-up timeout"
    );
}


module.exports = {
    isWarmupEnabled,
    runStartupWarmup,
    waitForAlertCatchup
};

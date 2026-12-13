const { redisClient } = require("./redis");

const {
    createPostgresPool,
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

async function runStartupWarmup() {

    console.log(
        "PostgreSQL startup warm-up enabled"
    );

    await prepareConsumerGroups();

    const pool = createPostgresPool();

    try {

        await checkPostgresConnection(pool);

        const result = await warmUpAlerts(
            getActiveAlerts(pool)
        );

        console.log(
            "PostgreSQL startup warm-up completed"
        );

        return result;

    } finally {

        await pool.end();
    }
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

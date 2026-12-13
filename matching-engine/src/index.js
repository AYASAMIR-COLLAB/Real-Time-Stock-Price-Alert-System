const {
    redisClient,
    alertReader,
    priceReader,
    connectRedis
} = require("./redis");

const {
    startAlertConsumer
} = require("./alertConsumer");

const {
    startPriceConsumer
} = require("./priceConsumer");

const {
    createPostgresPool
} = require("./postgres");

const {
    isWarmupEnabled,
    runStartupWarmup,
    waitForAlertCatchup
} = require("./startupWarmup");

async function main() {

    let pool = null;

    try {

        const warmupEnabled =
            isWarmupEnabled();

        await connectRedis();

        if (warmupEnabled) {

            pool = createPostgresPool();

            await runStartupWarmup(pool);

            const alertTask =
                startAlertConsumer(pool);

            await Promise.race([

                waitForAlertCatchup(),

                alertTask.then(() => {

                    throw new Error(
                        "Alert consumer stopped during startup"
                    );
                })
            ]);

            console.log(
                "Matching Engine Started"
            );

            await Promise.all([

                alertTask,

                startPriceConsumer()
            ]);

        } else {

            console.log(
                "PostgreSQL startup warm-up disabled"
            );

            console.log(
                "Matching Engine Started"
            );

            await Promise.all([

                startAlertConsumer(),

                startPriceConsumer()
            ]);
        }

    } catch (error) {

        console.error(
            "Matching Engine Error:",
            error.message
        );

        process.exitCode = 1;

        if (alertReader.isOpen) {

            alertReader.destroy();
        }

        if (priceReader.isOpen) {

            priceReader.destroy();
        }

        if (redisClient.isOpen) {

            await redisClient.close();
        }

    } finally {

        if (pool) {

            await pool.end();
        }
    }
}

main();

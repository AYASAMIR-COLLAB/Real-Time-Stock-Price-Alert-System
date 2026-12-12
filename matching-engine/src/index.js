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

async function main() {

    try {

        await connectRedis();

        console.log("Matching Engine Started");

        await Promise.all([
            startAlertConsumer(),
            startPriceConsumer()
        ]);

    } catch (error) {

        console.error(
            "Matching Engine Error:",
            error.message
        );

        process.exitCode = 1;

        if (alertReader.isOpen) {
            alertReader.destroy();
        }

        if (priceReader?.isOpen) {
        priceReader.destroy();
        }

        if (redisClient.isOpen) {
            await redisClient.close();
        }
    }
}

main();

const {
    redisClient,
    connectRedis
} = require("./redis");

const {
    generatePrices
} = require("./simulator");

const {
    publishPrice
} = require("./publisher");

let running = true;

process.on("SIGINT", () => {
    running = false;
});

process.on("SIGTERM", () => {
    running = false;
});

async function startSimulator() {

    await connectRedis();

    console.log("Price Simulator Started");

    const interval = Number(
        process.env.UPDATE_INTERVAL_MS || 1000
    );

    while (running) {

        const prices = generatePrices();

        for (const price of prices) {
            await publishPrice(price);
        }

        await new Promise((resolve) => {
            setTimeout(resolve, interval);
        });
    }
}

async function main() {
    try {
        await startSimulator();

    } catch (error) {
        console.error("Simulator Error:", error.message);
        process.exitCode = 1;

    } finally {
        if (redisClient.isOpen) {
            await redisClient.close();
        }
    }
}

main();

require("dotenv").config();

const { createClient } = require("redis");

const redisClient = createClient({
    url: process.env.REDIS_URL
});

const alertReader = redisClient.duplicate();
const priceReader = redisClient.duplicate();

redisClient.on("error", (error) => {
    console.error("Redis Error:", error.message);
});

alertReader.on("error", (error) => {
    console.error("Alert Reader Error:", error.message);
});

priceReader.on("error", (error) => {
    console.error("Price Reader Error:", error.message);
});

async function connectRedis() {

    await redisClient.connect();
    await alertReader.connect();
    await priceReader.connect();

    console.log("Connected to Redis successfully");
}

module.exports = {
    redisClient,
    alertReader,
    priceReader,
    connectRedis
};

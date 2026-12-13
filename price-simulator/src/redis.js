require("dotenv").config();

const { createClient } = require("redis");

const redisClient = createClient({
    url: process.env.REDIS_URL ||
        "redis://127.0.0.1:6379"
});

redisClient.on("error", error => {

    console.error(
        "Redis Error:",
        error.message
    );
});

async function connectRedis() {

    if (!redisClient.isOpen) {

        await redisClient.connect();
    }

    console.log("Connected to Redis successfully");
}

module.exports = {
    redisClient,
    connectRedis
};

const {
    redisClient,
    priceReader
} = require("./redis");

const { matchPrice } = require("./matcher");

const stream = process.env.PRICE_STREAM;
const group = process.env.PRICE_GROUP;
const consumer = process.env.PRICE_CONSUMER;

async function createPriceGroup() {

    try {

        await redisClient.xGroupCreate(
            stream,
            group,
            "$",
            { MKSTREAM: true }
        );

        console.log("Price Consumer Group created");

    } catch (error) {

        if (!error.message.includes("BUSYGROUP")) {
            throw error;
        }

        console.log("Price Consumer Group already exists");
    }
}

async function startPriceConsumer() {

    await createPriceGroup();

    console.log("Waiting for price.updated events...");

    while (true) {

        const result = await priceReader.xReadGroup(
            group,
            consumer,
            [
                {
                    key: stream,
                    id: ">"
                }
            ],
            {
                COUNT: 10,
                BLOCK: 5000
            }
        );

        if (!result) {
            continue;
        }

        for (const streamData of result) {

            for (const message of streamData.messages) {

                try {

                    const event = JSON.parse(
                        message.message.event
                    );

                    if (event.event_type === "price.updated") {

                        await matchPrice(event.data);
                    }

                    await redisClient.xAck(
                        stream,
                        group,
                        message.id
                    );

                } catch (error) {

                    console.error(
                        "Price Processing Error:",
                        error.message
                    );
                }
            }
        }
    }
}

module.exports = {
    startPriceConsumer
};

const { randomUUID } = require("crypto");
const { redisClient } = require("./redis");

async function publishPrice(priceData) {

    const event = {
        event_id: randomUUID(),
        event_type: "price.updated",
        occurred_at: new Date().toISOString(),
        version: 1,
        data: {
            symbol: priceData.symbol,
            current_price: priceData.current_price
        }
    };

    const streamName = process.env.PRICE_STREAM;

    const messageId = await redisClient.xAdd(
        streamName,
        "*",
        {
            event: JSON.stringify(event)
        }
    );

    console.log(
        `Published: ${priceData.symbol} | ` +
        `$${priceData.current_price} | ID: ${messageId}`
    );

    return messageId;
}

module.exports = {
    publishPrice
};

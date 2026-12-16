const { randomUUID } = require("node:crypto");

const { redisClient } = require("./redis");

const stream =
    process.env.PRICE_STREAM || "prices.events";

function createPriceEvent(priceData) {

    return {
        event_id: randomUUID(),

        event_type: "price.updated",

        occurred_at: new Date().toISOString(),

        version: 1,

        data: {
            symbol: priceData.symbol,
            current_price: priceData.current_price
        }
    };
}

async function publishPriceBatch(prices) {

    const requests = prices.map(priceData => {

        const event = createPriceEvent(priceData);

        return redisClient.xAdd(
            stream,
            "*",
            {
                event: JSON.stringify(event)
            }
        );
    });

    const results = await Promise.all(requests);

    return results.length;
}

module.exports = {
    createPriceEvent,
    publishPriceBatch
};

const { priceReader } = require("./redis");

const { matchPrice } = require("./matcher");

const {
    runStreamConsumer
} = require("./streamRecovery");

const {
    findUnmatchedPrefix
} = require("./priceBatch");

const stream = process.env.PRICE_STREAM;
const group = process.env.PRICE_GROUP;
const consumer = process.env.PRICE_CONSUMER;

async function handlePriceEvent(event) {

    if (event.event_type !== "price.updated") {
        return;
    }

    await matchPrice(event.data);
}

async function startPriceConsumer() {

    await runStreamConsumer({
        reader: priceReader,
        stream,
        group,
        consumer,
        startId: "$",
        handler: handlePriceEvent,
        fastPrefix: findUnmatchedPrefix
    });
}

module.exports = {
    startPriceConsumer
};

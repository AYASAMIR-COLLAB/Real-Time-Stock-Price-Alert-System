const { randomUUID } = require("crypto");
const { redisClient } = require("./redis");

async function publishTriggeredAlert(alert, currentPrice) {

    const event = {
        event_id: randomUUID(),
        event_type: "alert.triggered",
        occurred_at: new Date().toISOString(),
        version: 1,

        data: {
            alert_id: alert.alert_id,
            user_id: alert.user_id,
            symbol: alert.symbol,
            target_price: alert.target_price,
            current_price: currentPrice,
            direction: alert.direction
        }
    };

    const messageId = await redisClient.xAdd(
        process.env.NOTIFICATION_STREAM,
        "*",
        {
            event: JSON.stringify(event)
        }
    );

    console.log(
        `Alert triggered: ${alert.alert_id} | ` +
        `${alert.symbol} | $${currentPrice}`
    );

    console.log(`Trigger published: ${messageId}`);

    return messageId;
}

module.exports = {
    publishTriggeredAlert
};

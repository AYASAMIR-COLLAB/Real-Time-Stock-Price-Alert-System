const { randomUUID } = require("node:crypto");

const { redisClient } = require("./redis");

const { getKeys } = require("./alertStore");

const {
    TRIGGER_ALERT_SCRIPT
} = require("./alertScripts");

async function publishTriggeredAlert(alert, currentPrice) {

    const keys = getKeys(alert.symbol);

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

    const messageId = await redisClient.eval(
        TRIGGER_ALERT_SCRIPT,
        {
            keys: [
                keys.above,
                keys.below,
                keys.data,
                keys.triggered,
                process.env.NOTIFICATION_STREAM
            ],

            arguments: [
                String(alert.alert_id),
                JSON.stringify(event),
                JSON.stringify(alert)
            ]
        }
    );

    if (!messageId) {

        return null;
    }

    console.log(
        `Alert triggered: ${alert.alert_id} | ${alert.symbol} | $${currentPrice}`
    );

    console.log(
        `Trigger published: ${messageId}`
    );

    return messageId;
}

module.exports = {
    publishTriggeredAlert
};

const { redisClient } = require("./redis");

async function storeAlert(alert) {

    const key = `alerts:${alert.symbol}`;

    await redisClient.hSet(
        key,
        String(alert.alert_id),
        JSON.stringify(alert)
    );

    console.log(
        `Alert stored: ${alert.alert_id} | ` +
        `${alert.symbol} | ${alert.direction} | ` +
        `$${alert.target_price}`
    );
}

async function getAlerts(symbol) {

    const key = `alerts:${symbol}`;

    const alerts = await redisClient.hGetAll(key);

    return Object.values(alerts).map(
        (alert) => JSON.parse(alert)
    );
}

async function removeAlert(symbol, alertId) {

    const key = `alerts:${symbol}`;

    await redisClient.hDel(
        key,
        String(alertId)
    );
}

module.exports = {
    storeAlert,
    getAlerts,
    removeAlert
};

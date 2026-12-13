const { redisClient } = require("./redis");

const {
    STORE_ALERT_SCRIPT
} = require("./alertScripts");

function getKeys(symbol) {

    return {
        above: `alerts:${symbol}:above`,
        below: `alerts:${symbol}:below`,
        data: `alerts:${symbol}:data`,
        triggered: `alerts:${symbol}:triggered`
    };
}

async function storeAlert(alert) {

    const keys = getKeys(alert.symbol);

    const alertId = String(alert.alert_id);
    const targetPrice = Number(alert.target_price);

    if (!Number.isFinite(targetPrice)) {
        throw new Error("Invalid target price");
    }

    if (
        alert.direction !== "above" &&
        alert.direction !== "below"
    ) {
        throw new Error("Invalid alert direction");
    }

    const result = await redisClient.eval(
        STORE_ALERT_SCRIPT,
        {
            keys: [
                keys.above,
                keys.below,
                keys.data,
                keys.triggered
            ],

            arguments: [
                alertId,
                String(targetPrice),
                alert.direction,
                JSON.stringify(alert)
            ]
        }
    );

    return result === 1;
}

async function getMatchingAlerts(symbol, currentPrice) {

    const keys = getKeys(symbol);

    const price = Number(currentPrice);

    if (!Number.isFinite(price)) {
        throw new Error("Invalid price");
    }

    const [aboveIds, belowIds] = await Promise.all([

        redisClient.zRangeByScore(
            keys.above,
            "-inf",
            price
        ),

        redisClient.zRangeByScore(
            keys.below,
            price,
            "+inf"
        )
    ]);

    const matchingIds = [
        ...new Set([...aboveIds, ...belowIds])
    ];

    if (matchingIds.length === 0) {
        return [];
    }

    const alerts = await redisClient.hmGet(
        keys.data,
        matchingIds
    );

    return alerts
        .filter(value => value !== null)
        .map(value => JSON.parse(value));
}

async function removeAlert(symbol, alertId) {

    const keys = getKeys(symbol);

    const id = String(alertId);

    await redisClient.multi()

        .zRem(keys.above, id)

        .zRem(keys.below, id)

        .hDel(keys.data, id)

        .exec();
}

module.exports = {
    getKeys,
    storeAlert,
    getMatchingAlerts,
    removeAlert
};

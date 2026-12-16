const { redisClient } = require("./redis");

const { getKeys } = require("./alertStore");

const {
    getAlertById,
    mapAlert
} = require("./alertRepository");

async function removeIndexedAlert(symbol, alertId) {

    const keys = getKeys(symbol);

    const id = String(alertId);

    await redisClient
        .multi()
        .zRem(keys.above, id)
        .zRem(keys.below, id)
        .hDel(keys.data, id)
        .exec();
}

async function validateAlert(pool, alert) {

    if (!pool) {

        return alert;
    }

    if (
        !alert ||
        !Number.isSafeInteger(alert.alert_id) ||
        alert.alert_id <= 0 ||
        typeof alert.symbol !== "string" ||
        alert.symbol.trim().length === 0
    ) {

        throw new Error(
            "Invalid alert event data"
        );
    }

    const record = await getAlertById(
        pool,
        alert.alert_id
    );

    if (!record || record.status !== "active") {

        await removeIndexedAlert(
            alert.symbol,
            alert.alert_id
        );

        if (
            record?.symbol &&
            record.symbol !== alert.symbol
        ) {

            await removeIndexedAlert(
                record.symbol,
                alert.alert_id
            );
        }

        console.log(
            `Inactive alert ignored: ${alert.alert_id} | ` +
            `Status: ${record?.status || "not_found"}`
        );

        return null;
    }

    if (record.symbol !== alert.symbol) {

        await removeIndexedAlert(
            alert.symbol,
            alert.alert_id
        );
    }

    return mapAlert(record);
}

module.exports = {
    validateAlert,
    removeIndexedAlert
};

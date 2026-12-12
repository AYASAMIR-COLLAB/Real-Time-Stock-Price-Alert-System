const {
    getAlerts,
    removeAlert
} = require("./alertStore");

const {
    publishTriggeredAlert
} = require("./triggerPublisher");

function isMatched(alert, currentPrice) {

    const target = Number(alert.target_price);
    const current = Number(currentPrice);

    if (!Number.isFinite(target) ||
        !Number.isFinite(current)) {
        throw new Error("Invalid price");
    }

    if (alert.direction === "above") {
        return current >= target;
    }

    if (alert.direction === "below") {
        return current <= target;
    }

    return false;
}

async function matchPrice(priceData) {

    const symbol = priceData.symbol;
    const currentPrice = priceData.current_price;

    const alerts = await getAlerts(symbol);

    for (const alert of alerts) {

        if (isMatched(alert, currentPrice)) {

            await publishTriggeredAlert(
                alert,
                currentPrice
            );

            await removeAlert(
                symbol,
                alert.alert_id
            );
        }
    }
}

module.exports = {
    isMatched,
    matchPrice
};

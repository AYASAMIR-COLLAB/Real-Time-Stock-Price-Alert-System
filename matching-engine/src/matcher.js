const {
    getMatchingAlerts,
    removeAlert
} = require("./alertStore");

const {
    publishTriggeredAlert
} = require("./triggerPublisher");

function isMatched(alert, currentPrice) {

    const target = Number(alert.target_price);
    const current = Number(currentPrice);

    if (
        !Number.isFinite(target) ||
        !Number.isFinite(current)
    ) {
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

    const { symbol, current_price } = priceData;

    const matchingAlerts = await getMatchingAlerts(
        symbol,
        current_price
    );

    for (const alert of matchingAlerts) {

        if (isMatched(alert, current_price)) {

            await publishTriggeredAlert(
                alert,
                current_price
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

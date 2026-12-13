const { alertReader } = require("./redis");

const { storeAlert } = require("./alertStore");

const { validateAlert } = require("./alertValidation");

const {
    runStreamConsumer
} = require("./streamRecovery");

const stream = process.env.ALERT_STREAM;
const group = process.env.ALERT_GROUP;
const consumer = process.env.ALERT_CONSUMER;

async function handleAlertEvent(event, pool = null) {

    if (event.event_type !== "alert.created") {

        return;
    }

    const alert = await validateAlert(
        pool,
        event.data
    );

    if (!alert) {

        return false;
    }

    const stored = await storeAlert(alert);

    if (stored) {

        console.log(
            `Alert stored: ${alert.alert_id}`
        );

    } else {

        console.log(
            `Duplicate triggered alert ignored: ${alert.alert_id}`
        );
    }

    return stored;
}

async function startAlertConsumer(pool = null) {

    await runStreamConsumer({

        reader: alertReader,

        stream,

        group,

        consumer,

        startId: "0",

        handler: event =>
            handleAlertEvent(event, pool)
    });
}

module.exports = {
    startAlertConsumer,
    handleAlertEvent
};

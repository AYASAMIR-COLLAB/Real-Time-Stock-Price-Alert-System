const { alertReader } = require("./redis");

const { storeAlert } = require("./alertStore");

const {
    runStreamConsumer
} = require("./streamRecovery");

const stream = process.env.ALERT_STREAM;
const group = process.env.ALERT_GROUP;
const consumer = process.env.ALERT_CONSUMER;

async function handleAlertEvent(event) {

    if (event.event_type !== "alert.created") {
        return;
    }

    const stored = await storeAlert(event.data);

    if (stored) {

        console.log(
            `Alert stored: ${event.data.alert_id}`
        );

    } else {

        console.log(
            `Duplicate triggered alert ignored: ${event.data.alert_id}`
        );
    }
}

async function startAlertConsumer() {

    await runStreamConsumer({
        reader: alertReader,
        stream,
        group,
        consumer,
        startId: "0",
        handler: handleAlertEvent
    });
}

module.exports = {
    startAlertConsumer
};

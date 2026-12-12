const {
    redisClient,
    alertReader
} = require("./redis");

const { storeAlert } = require("./alertStore");

const stream = process.env.ALERT_STREAM;
const group = process.env.ALERT_GROUP;
const consumer = process.env.ALERT_CONSUMER;

async function createConsumerGroup() {

    try {

        await redisClient.xGroupCreate(
            stream,
            group,
            "0",
            { MKSTREAM: true }
        );

        console.log("Alert Consumer Group created");

    } catch (error) {

        if (!error.message.includes("BUSYGROUP")) {
            throw error;
        }

        console.log("Alert Consumer Group already exists");
    }
}

async function startAlertConsumer() {

    await createConsumerGroup();

    console.log("Waiting for alert.created events...");

    while (true) {

        const result = await alertReader.xReadGroup(
            group,
            consumer,
            [
                {
                    key: stream,
                    id: ">"
                }
            ],
            {
                COUNT: 10,
                BLOCK: 5000
            }
        );

        if (!result) {
            continue;
        }

        for (const streamData of result) {

            for (const message of streamData.messages) {

                try {

                    const event = JSON.parse(
                        message.message.event
                    );

                    if (event.event_type === "alert.created") {

                        await storeAlert(event.data);
                    }

                    await redisClient.xAck(
                        stream,
                        group,
                        message.id
                    );

                    console.log(
                        `Event acknowledged: ${message.id}`
                    );

                } catch (error) {

                    console.error(
                        "Alert Processing Error:",
                        error.message
                    );
                }
            }
        }
    }
}

module.exports = {
    startAlertConsumer
};

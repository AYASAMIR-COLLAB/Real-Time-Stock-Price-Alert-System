const { performance } = require("node:perf_hooks");

const { storeAlert } = require("./alertStore");

const BATCH_SIZE = 100;

async function warmUpAlerts(activeAlerts) {

    const startTime = performance.now();

    let totalAlerts = 0;
    let storedAlerts = 0;
    let skippedAlerts = 0;

    let batch = [];

    async function processBatch(alerts) {

        const results = await Promise.all(
            alerts.map(alert => storeAlert(alert))
        );

        for (const result of results) {

            totalAlerts++;

            if (result) {

                storedAlerts++;

            } else {

                skippedAlerts++;
            }
        }
    }

    for await (const alert of activeAlerts) {

        batch.push(alert);

        if (batch.length >= BATCH_SIZE) {

            await processBatch(batch);

            batch = [];
        }
    }

    if (batch.length > 0) {

        await processBatch(batch);
    }

    const executionTime =
        performance.now() - startTime;

    const result = {
        totalAlerts,
        storedAlerts,
        skippedAlerts,
        executionTime
    };

    console.log("\n===== Warm-up Results =====");

    console.log(`Total Alerts: ${totalAlerts}`);

    console.log(`Stored Alerts: ${storedAlerts}`);

    console.log(`Skipped Alerts: ${skippedAlerts}`);

    console.log(
        `Execution Time: ${executionTime.toFixed(2)} ms`
    );

    return result;
}

module.exports = {
    warmUpAlerts
};

const assert = require("node:assert/strict");
const { createClient } = require("redis");

const redisClient = createClient({
    url: "redis://127.0.0.1:6380"
});

redisClient.on("error", error => {
    console.error("Redis Error:", error.message);
});

const stream = process.env.PRICE_STREAM;

async function validateEvents() {

    try {

        assert.ok(
            stream?.startsWith("benchmark.simulator."),
            "Invalid benchmark stream"
        );

        await redisClient.connect();

        const messages = await redisClient.xRange(
            stream,
            "-",
            "+"
        );

        const symbols = new Map();
        const eventIds = new Set();

        assert.equal(messages.length, 25000);

        for (const message of messages) {

            const event = JSON.parse(
                message.message.event
            );

            assert.equal(
                event.event_type,
                "price.updated"
            );

            assert.equal(event.version, 1);

            assert.match(
                event.event_id,
                /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i
            );

            assert.equal(
                new Date(event.occurred_at).toISOString(),
                event.occurred_at
            );

            assert.match(
                event.data.symbol,
                /^[A-Z0-9]+$/
            );

            assert.match(
                event.data.current_price,
                /^\d+\.\d{2}$/
            );

            assert.ok(
                Number(event.data.current_price) > 0
            );

            eventIds.add(event.event_id);

            const symbol = event.data.symbol;

            symbols.set(
                symbol,
                (symbols.get(symbol) || 0) + 1
            );
        }

        assert.equal(eventIds.size, 25000);
        assert.equal(symbols.size, 5000);

        for (const count of symbols.values()) {

            assert.equal(count, 5);
        }

        console.log("\n===== Event Validation Results =====");

        console.log(`Total Events: ${messages.length}`);

        console.log(`Unique Event IDs: ${eventIds.size}`);

        console.log(`Unique Stock Symbols: ${symbols.size}`);

        console.log("Updates per Stock: 5");

        console.log("Duplicate Event IDs: 0");

        console.log("Invalid Events: 0");

        console.log("Validation: PASS");

    } catch (error) {

        console.error("VALIDATION FAILED:", error);

        process.exitCode = 1;

    } finally {

        if (redisClient.isOpen) {

            await redisClient.close();
        }
    }
}

validateEvents();

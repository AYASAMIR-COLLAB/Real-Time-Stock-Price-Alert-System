function parseStreamEvent(message) {

    const fields = message?.message;

    const rawEvent =
        fields?.event ?? fields?.payload;

    if (
        typeof rawEvent !== "string" ||
        rawEvent.trim().length === 0
    ) {

        throw new Error(
            "Missing or invalid Redis event field"
        );
    }

    let event;

    try {

        event = JSON.parse(rawEvent);

    } catch (error) {

        throw new Error(
            `Invalid event JSON: ${error.message}`
        );
    }

    if (
        !event ||
        typeof event !== "object" ||
        Array.isArray(event)
    ) {

        throw new Error(
            "Invalid event envelope"
        );
    }

    return event;
}

module.exports = {
    parseStreamEvent
};

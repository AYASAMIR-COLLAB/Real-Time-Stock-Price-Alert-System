const { redisClient } = require("./redis");
const { getKeys } = require("./alertStore");

const MAX_CHECK_SIZE = 64;

const UNMATCHED_PREFIX_SCRIPT = `
local function validType(key, expected)

    local actual = redis.call("TYPE", key).ok

    return actual == "none" or actual == expected

end

for i = 1, #ARGV do

    local offset = (i - 1) * 3

    local aboveKey = KEYS[offset + 1]
    local belowKey = KEYS[offset + 2]
    local dataKey = KEYS[offset + 3]

    local price = ARGV[i]

    if not validType(aboveKey, "zset")
        or not validType(belowKey, "zset")
        or not validType(dataKey, "hash") then

        return i - 1

    end

    local aboveCount = redis.call(
        "ZCOUNT",
        aboveKey,
        "-inf",
        price
    )

    if aboveCount > 0 then
        return i - 1
    end

    local belowCount = redis.call(
        "ZCOUNT",
        belowKey,
        price,
        "+inf"
    )

    if belowCount > 0 then
        return i - 1
    end

end

return #ARGV
`;

async function findUnmatchedPrefix(
    messages,
    startIndex = 0
) {

    const keys = [];
    const prices = [];

    const endIndex = Math.min(
        messages.length,
        startIndex + MAX_CHECK_SIZE
    );

    for (let i = startIndex; i < endIndex; i++) {

        let event;

        try {

            event = JSON.parse(
                messages[i].message.event
            );

        } catch {

            break;
        }

        if (
            event?.event_type !== "price.updated" ||
            typeof event.data?.symbol !== "string" ||
            event.data.symbol.length === 0 ||
            typeof event.data.current_price !== "string"
        ) {
            break;
        }

        const price = Number(
            event.data.current_price
        );

        if (!Number.isFinite(price)) {

            break;
        }

        const alertKeys = getKeys(
            event.data.symbol
        );

        keys.push(
            alertKeys.above,
            alertKeys.below,
            alertKeys.data
        );

        prices.push(String(price));
    }

    if (prices.length === 0) {

        return 0;
    }

    const result = await redisClient.eval(
        UNMATCHED_PREFIX_SCRIPT,
        {
            keys,
            arguments: prices
        }
    );

    return Number(result);
}

module.exports = {
    findUnmatchedPrefix
};

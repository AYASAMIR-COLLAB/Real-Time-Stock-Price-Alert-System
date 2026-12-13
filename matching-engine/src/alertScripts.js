const CHECK_KEY_TYPES = `
local function checkType(key, expected)
    local actual = redis.call("TYPE", key).ok

    if actual ~= "none" and actual ~= expected then
        error("Unexpected Redis key type: " .. key)
    end
end
`;

const STORE_ALERT_SCRIPT = CHECK_KEY_TYPES + `
checkType(KEYS[1], "zset")
checkType(KEYS[2], "zset")
checkType(KEYS[3], "hash")
checkType(KEYS[4], "set")

local alertId = ARGV[1]
local targetPrice = tonumber(ARGV[2])
local direction = ARGV[3]
local alertData = ARGV[4]

if redis.call("SISMEMBER", KEYS[4], alertId) == 1 then
    return 0
end

if direction ~= "above" and direction ~= "below" then
    return redis.error_reply("Invalid alert direction")
end

if targetPrice == nil then
    return redis.error_reply("Invalid target price")
end

redis.call("HSET", KEYS[3], alertId, alertData)

if direction == "above" then

    redis.call("ZREM", KEYS[2], alertId)
    redis.call("ZADD", KEYS[1], targetPrice, alertId)

else

    redis.call("ZREM", KEYS[1], alertId)
    redis.call("ZADD", KEYS[2], targetPrice, alertId)

end

return 1
`;

const TRIGGER_ALERT_SCRIPT = CHECK_KEY_TYPES + `
checkType(KEYS[1], "zset")
checkType(KEYS[2], "zset")
checkType(KEYS[3], "hash")
checkType(KEYS[4], "set")
checkType(KEYS[5], "stream")

local alertId = ARGV[1]
local eventData = ARGV[2]
local expectedAlert = ARGV[3]

if redis.call("SISMEMBER", KEYS[4], alertId) == 1 then
    return false
end

local storedAlert = redis.call(
    "HGET", KEYS[3], alertId
)

if not storedAlert then
    return false
end

if storedAlert ~= expectedAlert then
    return false
end

local messageId = redis.call(
    "XADD",
    KEYS[5],
    "*",
    "event",
    eventData
)

redis.call("SADD", KEYS[4], alertId)

redis.call("ZREM", KEYS[1], alertId)
redis.call("ZREM", KEYS[2], alertId)

redis.call("HDEL", KEYS[3], alertId)

return messageId
`;

const MATCH_ALERTS_SCRIPT = CHECK_KEY_TYPES + `
checkType(KEYS[1], "zset")
checkType(KEYS[2], "zset")
checkType(KEYS[3], "hash")

local price = ARGV[1]

local aboveIds = redis.call(
    "ZRANGE",
    KEYS[1],
    "-inf",
    price,
    "BYSCORE"
)

local belowIds = redis.call(
    "ZRANGE",
    KEYS[2],
    price,
    "+inf",
    "BYSCORE"
)

local alerts = {}
local seen = {}

local function collectAlerts(ids)

    for _, alertId in ipairs(ids) do

        if not seen[alertId] then

            seen[alertId] = true

            local alertData = redis.call(
                "HGET",
                KEYS[3],
                alertId
            )

            if alertData then

                alerts[#alerts + 1] = alertData

            end

        end

    end

end

collectAlerts(aboveIds)
collectAlerts(belowIds)

return alerts
`;

module.exports = {
    STORE_ALERT_SCRIPT,
    TRIGGER_ALERT_SCRIPT,
    MATCH_ALERTS_SCRIPT
};

const test = require("node:test");
const assert = require("node:assert/strict");

const { isMatched } = require("../src/matcher");

test("Above: current price exceeds target price", () => {

    const alert = {
        target_price: "190.00",
        direction: "above"
    };

    assert.equal(isMatched(alert, "190.50"), true);
});

test("Above: current price equals target price", () => {

    const alert = {
        target_price: "190.00",
        direction: "above"
    };

    assert.equal(isMatched(alert, "190.00"), true);
});

test("Above: current price is below target price", () => {

    const alert = {
        target_price: "190.00",
        direction: "above"
    };

    assert.equal(isMatched(alert, "189.50"), false);
});

test("Below: current price is below target price", () => {

    const alert = {
        target_price: "250.00",
        direction: "below"
    };

    assert.equal(isMatched(alert, "249.50"), true);
});

test("Below: current price equals target price", () => {

    const alert = {
        target_price: "250.00",
        direction: "below"
    };

    assert.equal(isMatched(alert, "250.00"), true);
});

test("Below: current price exceeds target price", () => {

    const alert = {
        target_price: "250.00",
        direction: "below"
    };

    assert.equal(isMatched(alert, "251.00"), false);
});

test("Invalid current price", () => {

    const alert = {
        target_price: "190.00",
        direction: "above"
    };

    assert.throws(
        () => isMatched(alert, "invalid"),
        /Invalid price/
    );
});

test("Invalid target price", () => {

    const alert = {
        target_price: "invalid",
        direction: "above"
    };

    assert.throws(
        () => isMatched(alert, "190.00"),
        /Invalid price/
    );
});

test("Invalid direction", () => {

    const alert = {
        target_price: "190.00",
        direction: "unknown"
    };

    assert.equal(isMatched(alert, "191.00"), false);
});

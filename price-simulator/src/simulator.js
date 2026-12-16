function createSimulator(stockCount = 5000) {

    if (
        !Number.isInteger(stockCount) ||
        stockCount < 1 ||
        stockCount > 5000
    ) {
        throw new Error("Invalid stock count");
    }

    const stocks = [
        { symbol: "AAPL", price: 189 },
        { symbol: "TSLA", price: 250 },
        { symbol: "MSFT", price: 420 },
        { symbol: "AMZN", price: 210 },
        { symbol: "GOOGL", price: 175 }
    ].slice(0, stockCount);

    while (stocks.length < stockCount) {

        const index = stocks.length - 4;

        stocks.push({
            symbol: `SIM${String(index).padStart(4, "0")}`,
            price: Number(
                (50 + Math.random() * 450).toFixed(2)
            )
        });
    }

    let cursor = 0;

    function generatePrices(count) {

        const updates = [];

        for (let i = 0; i < count; i++) {

            const stock = stocks[cursor];

            const change = Math.random() * 2 - 1;

            stock.price = Math.max(
                0.01,
                Number(
                    (stock.price + change).toFixed(2)
                )
            );

            updates.push({
                symbol: stock.symbol,
                current_price: stock.price.toFixed(2)
            });

            cursor = (cursor + 1) % stocks.length;
        }

        return updates;
    }

    return {
        stockCount: stocks.length,
        generatePrices
    };
}

module.exports = {
    createSimulator
};

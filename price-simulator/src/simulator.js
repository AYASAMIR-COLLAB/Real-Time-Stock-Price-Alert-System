const stocks = [
    { symbol: "AAPL", price: 189.00 },
    { symbol: "TSLA", price: 250.00 },
    { symbol: "MSFT", price: 420.00 },
    { symbol: "AMZN", price: 210.00 },
    { symbol: "GOOGL", price: 175.00 }
];

function generatePrices() {
    return stocks.map((stock) => {

        const change = Math.random() * 2 - 1;

        stock.price = Math.max(
            0.01,
            Number((stock.price + change).toFixed(2))
        );

        return {
            symbol: stock.symbol,
            current_price: stock.price.toFixed(2)
        };
    });
}

module.exports = {
    generatePrices
};

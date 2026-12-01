# Pulse Signals

Live intraday trade signals for the top 100 crypto coins by market cap (positions opened and closed within a day).

Open `index.html` in any browser, or use the GitHub Pages link. It needs no account or API key. It reads free public data from Binance USDT-M Futures (prices, funding, open interest, liquidations, order book), CoinGecko (market cap and supply) and CryptoCompare (headlines).

- `index.html` is the built page, with TradingView Lightweight Charts 4.1.3 (Apache 2.0) inlined.
- `src/app.html` is the same page without the chart library. The library goes in at the `/*__LWC__*/` marker.

Signals are rule-based and meant for research and testing. They are not financial advice.

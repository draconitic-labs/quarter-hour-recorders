# API evidence

Reviewed 2026-07-28:

- Kalshi [Get Markets](https://docs.kalshi.com/api-reference/market/get-markets)
  documents exact market identity, rule/precision/status/result fields and the
  batched `tickers` filter.
- Kalshi [Get Market Orderbook](https://docs.kalshi.com/api-reference/market/get-market-orderbook)
  documents the fixed-point yes/no bid levels used by the public low-rate
  fallback.
- Kalshi [Get Multiple Market Orderbooks](https://docs.kalshi.com/api-reference/market/get-multiple-market-orderbooks)
  requires authentication, so the keyless installation does not use it.
- Kalshi [Get Trades](https://docs.kalshi.com/api-reference/market/get-trades)
  documents trade ID, fixed-point quantity/prices, taker classifications,
  timestamps and cursor pagination.
- Kalshi [WebSocket API](https://docs.kalshi.com/websockets/websocket-connection)
  documents the authenticated handshake and production endpoint.
- Kalshi [Orderbook Updates](https://docs.kalshi.com/websockets/orderbook-updates)
  documents snapshot/delta sequence and fixed-point level updates.
- Kalshi [Market & Event Lifecycle](https://docs.kalshi.com/websockets/market-&-event-lifecycle)
  documents lifecycle frames.
- Kalshi [CF Benchmarks Value Feed](https://docs.kalshi.com/websockets/cf-benchmarks-value-feed)
  documents the official benchmark channel.
- Kalshi [CF Benchmarks REST Passthrough](https://docs.kalshi.com/api-reference/cf-benchmarks/cf-benchmarks-rest-passthrough)
  documents authenticated, entitled index discovery/value passthrough.
- CF Benchmarks [Indices API](https://docs.cfbenchmarks.com/api-reference/indices/get-indices)
  documents index ID, base, quote, decimals and resolution metadata used for
  dynamic RTI mapping rather than guessed identifiers.

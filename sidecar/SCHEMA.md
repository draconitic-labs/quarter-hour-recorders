# Kalshi Archivist sidecar schema v5

V5 is a new envelope written under a separate generation root. It does not
alter the canonical Archivist v1-v4 rows or their meanings.

## Timestamp and ordering semantics

All `*_ts_ms` values are signed Unix milliseconds in UTC.

- `source_event_ts_ms`: time asserted by the source. It is `null` when the
  source supplies no event time.
- `arrival_ts_ms`: local wall-clock time immediately after the HTTP/WebSocket
  payload was yielded to the collector, or after a complete canonical gzip
  member was observed.
- `processing_ts_ms`: local wall-clock time when the record was enveloped for
  append.
- `receive_seq`: unsigned collector ordering key. Allocation and append share
  the writer lock, so values increase in file order. Startup resumes after the
  highest durable value in the closed/recovered manifest.
- `source_sequence`: the source's native identifier, preserved even when the
  filtered channel does not promise contiguity.
- `source_sequence_scope`: the native contiguous sequence namespace, such as a
  Kalshi subscription ID. Gap checks run only when this is non-null.

Startup seeds the bounded runtime deduplicator from the 200,000 newest durable
keys, preventing normal reconnect/restart overlap from duplicating recent rows.

Event, arrival, and processing time are never substituted for one another.
Replay should use `arrival_ts_ms` plus `receive_seq` to reconstruct what was
locally observable at a decision instant.

## Common envelope

| Field | Type and semantics |
|---|---|
| `schema` | Constant `kalshi-archivist-sidecar`. |
| `schema_version` | Integer `5`. |
| `record_type` | Record class below. |
| `source_event_ts_ms` | Nullable source time. |
| `arrival_ts_ms` | Local arrival/observation time. |
| `processing_ts_ms` | Local envelope/append time. |
| `receive_seq` | Durable monotonic generation sequence. |
| `source` | Exact source/transport name. |
| `connection_session_id` | UUID per network or observer session. |
| `source_sequence` | Nullable native sequence/update ID. |
| `source_sequence_scope` | Nullable contiguous namespace. |
| `identity` | Asset, series, event, market ticker, exact strike text, open and close times. |
| `collector` | Generation, executable SHA-256, configuration SHA-256. |
| `payload_sha256` | SHA-256 of canonical compact JSON serialization of `payload`. |
| `dedupe_key` | Deterministic source-aware identity. |
| `payload` | Unmodified source payload, or an explicitly versioned derived payload. |

Kalshi prices and quantities stay as native decimal strings. They are dollar
prices in `[0,1]` and fixed-point contract counts. Canonical v1 integer-cent
fields are not reinterpreted. Public venue numeric strings remain strings.

## Record classes and deduplication

| `record_type` | Meaning | Deduplication key |
|---|---|---|
| `collector_start`, `collector_stop` | Process/session boundary. | generation + collector session |
| `canonical_window` | Read-only observation of canonical v1 `w`. | asset + `w` + canonical row hash |
| `canonical_book_top` | Read-only observation of canonical v2 `b2`. | asset + `b2` + canonical row hash |
| `canonical_spot` | Read-only observation of canonical v1 `s`. | asset + `s` + canonical row hash |
| `canonical_settlement` | Read-only observation of canonical v1 `r`. | asset + `r` + canonical row hash |
| `canonical_rollover` | Change in exact canonical market ticker. | asset + previous ticker + next ticker |
| `kalshi_market_state` | Batched public market definition/status, including rule and result fields. | ticker + status + payload hash |
| `kalshi_orderbook_snapshot` | Complete depth from the public single-market REST book. | ticker + raw payload hash |
| `kalshi_orderbook_derived` | Versioned best bid/ask, spread, displayed depth, empty/crossed/inconsistent flags. | ticker + source payload hash |
| `kalshi_orderbook_delta` | Authenticated native fixed-point book snapshot/delta frame. | session + subscription ID + source sequence + payload hash |
| `kalshi_trade` | Exact public or authenticated trade print. | exchange trade ID |
| `kalshi_ticker` | Authenticated Kalshi ticker frame. | session + subscription ID + source sequence + payload hash |
| `kalshi_lifecycle` | Authenticated market lifecycle/status frame. | session + subscription ID + source sequence + payload hash |
| `official_benchmark` | CF Benchmarks RTI/current and final-minute state. | index ID + source sequence + raw payload hash |
| `coinbase_ticker` | Native Coinbase ticker projection. | product + trade ID |
| `kraken_ticker` | Native Kraken v2 ticker update. | symbol + raw payload hash |
| `kalshi_series_metadata` | Versioned series definition and settlement source/rules. | series + payload hash |
| `kalshi_fee_changes` | Historical/effective fee coefficient and multiplier data. | series + payload hash |
| `kalshi_incentives` | Incentive/liquidity-program metadata. | payload hash |
| `subscription_state` | Connected channel, ticker, and benchmark subscription set. | session |
| `authenticated_source_disabled` | Fail-closed explanation when no approved read-only credential is available. | generation |
| `health_summary` | Compact per-source and storage telemetry. | collector session + interval |
| `gap_begin`, `gap_end` | Explicit outage/sequence-gap boundaries sharing `gap_id`. | source + session + gap ID + boundary |
| `source_sequence_anomaly` | Non-monotonic contiguous source sequence. | source + previous + current |
| `recovery` | Startup recovery/reconciliation action. | abandoned file/action |

`official_benchmark.payload.raw` preserves the complete Kalshi frame. The
normalized view retains `index_id`, current CF data, `received_at`,
`avg_60s_data`, `last_60s_windowed_average_15min`, samples observed, and samples
remaining when supplied. Missing fields remain `null`; they are not inferred.

`kalshi_orderbook_derived` complements the highest displayed no bid to form the
yes ask. It never replaces its raw snapshot. The derivation uses decimal
floating arithmetic only for the convenience fields; authoritative levels are
the exact strings in the raw record.

## Health payload

Per-source state includes connection status, last source event and arrival,
reconnects, explicit gaps, non-monotonic sequences, duplicates, malformed and
correction counts, records, and arrival-lag min/max/sum/sample count. The
summary also includes per-record-class counts, synchronous queue backlog,
latest append latency, dropped count, disk free/minimum, open-chunk age, last
flush, rotation state, and a read-only canonical process probe. External clock
offset is `null` unless a trusted clock source is configured.

## Chunk and manifest boundaries

Each `ChunkEntry` declares:

- inclusive minimum and exclusive maximum-plus-one arrival boundaries;
- minimum/maximum source event time and receive sequence;
- SHA-256, compressed bytes, records, schema versions, record-class counts,
  sources, and recovery status.

The `.jsonl.open` file is not exportable. Closed `.jsonl.gz` files are immutable
and are the only input to full or incremental exports.

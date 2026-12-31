# Quarter Hour Recorders

Four recorders for Kalshi's 15-minute crypto markets. They only read: none of them can place an order.

They're part of [Quarter Hour](https://flintglade.com/quarter-hour/), a free set of software and recordings for these markets.

| Folder | What it records | Needs |
|---|---|---|
| [`archivist/`](#archivist) | Best bid and ask, spot price, targets, results and trade totals for every 15-minute crypto market. About 20 MB a day | Nothing. No key or account |
| [`sidecar/`](#sidecar) | Adds full books, single trades and Kraken to the Archivist | Nothing |
| [`all-15m/`](#every-15-minute-market) | Every order book change and trade in every 15-minute crypto market, the settlement index, Coinbase and Kraken | A Kalshi API key |
| [`desktop/`](#desktop-recorder) | Bitcoin, Ethereum, Solana and HYPE from Kalshi and ten other venues, in a window with live charts | A Kalshi API key |

What they recorded from August to December 2026 is [free to download](https://huggingface.co/datasets/flintglade/quarter-hour-recordings). The recorder that also covers the hourly markets is part of [Quarter Hour Sim](https://github.com/draconitic-labs/quarter-hour-sim), which replays the recordings.

You need Linux, and [Rust](https://rustup.rs) for everything except `all-15m`, which uses Python 3.11 or later.

## API key

A Kalshi API key is free with an account. Give it read access only, then save it in the recorder's own folder, as `all-15m/secrets/` or `desktop/secrets/`:

- `key-id.json`: `{"key_id": "YOUR-KEY-ID"}`
- `private-key.pem`: the private key file from Kalshi

Run `chmod 600 secrets/*` afterwards. Git ignores the folder.

## Archivist

```sh
cd archivist
cargo run --release
```

It finds the markets by itself and writes one file per coin and day to `archivist/data/`. New 15-minute markets are picked up daily. A crash loses at most the last 30 seconds. `config.toml` sets the folder, the pace of requests and the disk limits.

Every row is one JSON object, and `data/SCHEMA.md` explains each type:

```sh
zcat data/2026-12-31/BTC.jsonl.gz | head
```

`cargo run --release -- report 2026-12 data` writes a Markdown page for a month with spreads by hour and how often YES won at each price.

## Sidecar

Run it beside the Archivist. In `sidecar/config.toml`, point `canonical_archive_root` and `series_cache` at the Archivist's data folder and choose an `archive_root`.

```sh
cd sidecar
cargo run --release -- run config.toml
```

[SCHEMA.md](sidecar/SCHEMA.md) describes its rows, and `export config.toml FOLDER` copies out the finished files with a checksum for each.

## Every 15-minute market

```sh
cd all-15m
pip install -r requirements.txt
./bin/run-recorder
```

Files go to `all-15m/recordings/all-kalshi-15m/DAY/`, one per hour. Once a second it also writes a row per market with the book, the spot price and the index together. That is about 35 GB a day, or 3 GB after `zstd`. It stops when less than 20 GB is free.

To keep it running, put this repository in your home folder and install the service:

```sh
cp systemd/kalshi-15m-recorder.service ~/.config/systemd/user/
systemctl --user enable --now kalshi-15m-recorder
```

## Desktop recorder

The window uses [wisp](https://github.com/draconitic-labs/wisp) and needs WebKitGTK 4.1: `webkit2gtk4.1` on Fedora, `libwebkit2gtk-4.1-0` on Debian and Ubuntu.

```sh
cd desktop
cargo run --release
```

Recording starts when you press START. `--autostart` starts it with the window, and `--capture-seconds 3600` records for an hour without one. Each session is a folder in `desktop/records/` with one file per source, and `scripts/validate-session.py records/SESSION` checks it.

Venues besides Kalshi: Coinbase, Kraken, Gemini, Hyperliquid, OKX, Bitget, Gate, dYdX, Polymarket and Limitless. `config/streams.json` turns coins and venues on or off.

## License

[MIT](LICENSE). Not affiliated with Kalshi.

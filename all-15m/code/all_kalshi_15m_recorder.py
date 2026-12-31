#!/usr/bin/env python3
"""Read-only, multiplexed recorder for every Kalshi 15-minute crypto market."""

from __future__ import annotations

import argparse
import asyncio
import base64
import contextlib
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
import fcntl
import json
import logging
from logging.handlers import RotatingFileHandler
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import time
import tomllib
from typing import Any, Mapping
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed, InvalidStatus, WebSocketException

from stream_protocol import (
    KalshiOrderBookReconciler,
    asset_symbol_from_reference_id,
    build_cfbenchmarks_subscribe,
    build_lifecycle_subscribe,
    build_orderbook_subscribe,
    build_ticker_subscribe,
    build_trade_subscribe,
    build_update_subscription,
    coinbase_product_id,
    extract_cf_benchmark_ids,
    kraken_symbol,
    map_market_to_series,
    select_fifteen_min_crypto_series,
)


SCHEMA = "all-kalshi-15m-recorder-v1"
WS_SIGNING_PATH = "/trade-api/ws/v2"
PRIVATE_INBOUND_TYPES = {
    "fill",
    "market_position",
    "user_order",
    "order_group_updates",
    "communications",
}
PUBLIC_KALSHI_TYPES = {
    "orderbook_snapshot",
    "orderbook_delta",
    "ticker",
    "trade",
    "market_lifecycle_v2",
    "event_lifecycle",
    "event_fee_update",
    "cfbenchmarks_value",
    "cfbenchmarks_value_indexlist",
    "subscribed",
    "ok",
    "error",
    "heartbeat",
}
DEFAULT_SERIES = {
    "KXADA15M": "Cardano 15 Minute",
    "KXBCH15M": "Bitcoin Cash 15 Minute",
    "KXBNB15M": "BNB 15 Minute",
    "KXBTC15M": "Bitcoin price up down",
    "KXCRYPTOCOMP15M": "Crypto Comparison 15 minute",
    "KXCRYPTOLEAD15M": "Coin Race 15 minutes",
    "KXDOGE15M": "Dogecoin 15 Minute",
    "KXETH15M": "ETH 15M price up down",
    "KXHYPE15M": "Hype 15 min",
    "KXNEAR15M": "NEAR 15m",
    "KXSOL15M": "Solana 15 minutes",
    "KXTON15M": "TON 15m",
    "KXXRP15M": "XRP 15 Minute",
    "KXZEC15M": "Zcash 15min",
}
DIRECT_ASSET_BY_SERIES = {
    "KXADA15M": "ADA",
    "KXBCH15M": "BCH",
    "KXBNB15M": "BNB",
    "KXBTC15M": "BTC",
    "KXDOGE15M": "DOGE",
    "KXETH15M": "ETH",
    "KXHYPE15M": "HYPE",
    "KXNEAR15M": "NEAR",
    "KXSOL15M": "SOL",
    "KXTON15M": "TON",
    "KXXRP15M": "XRP",
    "KXZEC15M": "ZEC",
}
REFERENCE_BY_ASSET = {
    "ADA": "ADAUSD_RTI",
    "BCH": "BCHUSD_RTI",
    "BNB": "BNBUSD_RTI",
    "BTC": "BRTI",
    "DOGE": "DOGEUSD_RTI",
    "ETH": "ETHUSD_RTI",
    "HYPE": "HYPEUSD_RTI",
    "NEAR": "NEARUSD_RTI",
    "SOL": "SOLUSD_RTI",
    "TON": "TONUSD_RTI",
    "XRP": "XRPUSD_RTI",
    "ZEC": "ZECUSD_RTI",
}
KRAKEN_ASSET_ALIASES = {"XBT": "BTC", "XDG": "DOGE"}
KEY_ID_RE = re.compile(r"^[A-Za-z0-9_-]{8,256}$")
RULE_REFERENCE_RE = re.compile(r"(?<![A-Z0-9_])([A-Z0-9]+)USDRTI(?![A-Z0-9_])")


class RecorderError(RuntimeError):
    """Expected fatal recorder error."""


class HttpStatusError(RecorderError):
    def __init__(self, status: int, endpoint: str) -> None:
        super().__init__(f"HTTP {status} from {endpoint}")
        self.status = status
        self.endpoint = endpoint


@dataclass(frozen=True)
class Settings:
    project_root: Path
    config_path: Path
    rest_base: str
    kalshi_ws: str
    key_id_file: Path
    private_key_file: Path
    market_refresh_seconds: int
    series_refresh_seconds: int
    rest_minimum_interval_seconds: float
    rest_429_backoff_seconds: float
    rest_maximum_backoff_seconds: float
    coinbase_ws: str
    coinbase_products_url: str
    kraken_ws: str
    kraken_products_url: str
    product_refresh_seconds: int
    candidate_assets: tuple[str, ...]
    recording_dir: Path
    runtime_dir: Path
    sample_interval_ms: int
    status_interval_seconds: int
    flush_interval_seconds: float
    rotation_seconds: int
    rotation_max_bytes: int
    queue_max_records: int
    minimum_free_bytes: int


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, type=Path)
    parser.add_argument(
        "--check-config",
        action="store_true",
        help="validate the safe read-only configuration, then exit",
    )
    parser.add_argument(
        "--run-seconds",
        type=int,
        default=0,
        help="stop after N seconds (verification only; zero means continuous)",
    )
    return parser.parse_args()


def _inside(path: Path, root: Path) -> bool:
    try:
        path.relative_to(root)
    except ValueError:
        return False
    return True


def _resolve_project_path(root: Path, raw: str, field_name: str) -> Path:
    path = Path(raw)
    resolved = (path if path.is_absolute() else root / path).resolve()
    if not _inside(resolved, root):
        raise RecorderError(f"{field_name} must remain inside the copied project")
    return resolved


def load_settings(config_path: Path) -> Settings:
    config_path = config_path.resolve()
    if not config_path.is_file():
        raise RecorderError(f"config does not exist: {config_path}")
    project_root = config_path.parent.parent.resolve()
    with config_path.open("rb") as handle:
        raw = tomllib.load(handle)
    if raw.get("schema_version") != 1:
        raise RecorderError("unsupported recorder config schema")
    if raw.get("privacy", {}).get("record_private_account") is not False:
        raise RecorderError("private-account recording must remain disabled")

    kalshi = raw["kalshi"]
    spot = raw["spot"]
    recording = raw["recording"]
    key_id_file = _resolve_project_path(project_root, kalshi["key_id_file"], "key_id_file")
    private_key_file = _resolve_project_path(
        project_root, kalshi["private_key_file"], "private_key_file"
    )
    if "write" in key_id_file.name.lower() or "write" in private_key_file.name.lower():
        raise RecorderError("the recorder refuses write-credential paths")
    for secret_path in (key_id_file, private_key_file):
        if not secret_path.is_file():
            raise RecorderError(f"required read-only credential file is missing: {secret_path}")
        if secret_path.stat().st_mode & 0o077:
            raise RecorderError(f"credential permissions are too broad: {secret_path}")

    rest_base = str(kalshi["rest_base"]).rstrip("/")
    kalshi_ws = str(kalshi["websocket_url"])
    if rest_base != "https://external-api.kalshi.com/trade-api/v2":
        raise RecorderError("Kalshi REST host is not the approved production public endpoint")
    if kalshi_ws != "wss://external-api-ws.kalshi.com/trade-api/ws/v2":
        raise RecorderError("Kalshi WebSocket host is not the approved production endpoint")

    settings = Settings(
        project_root=project_root,
        config_path=config_path,
        rest_base=rest_base,
        kalshi_ws=kalshi_ws,
        key_id_file=key_id_file,
        private_key_file=private_key_file,
        market_refresh_seconds=int(kalshi["market_refresh_seconds"]),
        series_refresh_seconds=int(kalshi["series_refresh_seconds"]),
        rest_minimum_interval_seconds=float(kalshi["rest_minimum_interval_seconds"]),
        rest_429_backoff_seconds=float(kalshi["rest_429_backoff_seconds"]),
        rest_maximum_backoff_seconds=float(kalshi["rest_maximum_backoff_seconds"]),
        coinbase_ws=str(spot["coinbase_websocket_url"]),
        coinbase_products_url=str(spot["coinbase_products_url"]),
        kraken_ws=str(spot["kraken_websocket_url"]),
        kraken_products_url=str(spot["kraken_products_url"]),
        product_refresh_seconds=int(spot["product_refresh_seconds"]),
        candidate_assets=tuple(str(asset).upper() for asset in spot["candidate_assets"]),
        recording_dir=_resolve_project_path(
            project_root, recording["directory"], "recording.directory"
        ),
        runtime_dir=_resolve_project_path(
            project_root, recording["runtime_directory"], "recording.runtime_directory"
        ),
        sample_interval_ms=int(recording["sample_interval_ms"]),
        status_interval_seconds=int(recording["status_interval_seconds"]),
        flush_interval_seconds=float(recording["flush_interval_seconds"]),
        rotation_seconds=int(recording["rotation_seconds"]),
        rotation_max_bytes=int(recording["rotation_max_bytes"]),
        queue_max_records=int(recording["queue_max_records"]),
        minimum_free_bytes=int(recording["minimum_free_gib"]) * 1024**3,
    )
    if settings.market_refresh_seconds < 60:
        raise RecorderError("Kalshi market refresh must be at least 60 seconds")
    if settings.rest_minimum_interval_seconds < 2:
        raise RecorderError("Kalshi REST requests must be spaced by at least two seconds")
    if not 100 <= settings.sample_interval_ms <= 60_000:
        raise RecorderError("sample interval is outside the safe range")
    if settings.queue_max_records < 1_000:
        raise RecorderError("writer queue is too small")
    return settings


def configure_logging(settings: Settings) -> logging.Logger:
    settings.runtime_dir.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("kalshi_15m_recorder")
    logger.setLevel(logging.INFO)
    logger.handlers.clear()
    formatter = logging.Formatter("%(asctime)sZ %(levelname)s %(message)s")
    formatter.converter = time.gmtime
    file_handler = RotatingFileHandler(
        settings.runtime_dir / "recorder.log",
        maxBytes=10 * 1024 * 1024,
        backupCount=5,
        encoding="utf-8",
    )
    file_handler.setFormatter(formatter)
    logger.addHandler(file_handler)
    stderr_handler = logging.StreamHandler()
    stderr_handler.setFormatter(formatter)
    logger.addHandler(stderr_handler)
    return logger


def utc_now_text(unix_ms: int | None = None) -> str:
    timestamp = time.time() if unix_ms is None else unix_ms / 1000
    return datetime.fromtimestamp(timestamp, UTC).isoformat(timespec="milliseconds")


def atomic_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    with temporary.open("w", encoding="utf-8") as handle:
        json.dump(value, handle, sort_keys=True, separators=(",", ":"), default=str)
        handle.write("\n")
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temporary, path)


def read_json_if_present(path: Path) -> Any:
    try:
        with path.open("r", encoding="utf-8") as handle:
            return json.load(handle)
    except (FileNotFoundError, json.JSONDecodeError, OSError):
        return None


def unix_ms_from_market(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        number = int(value)
        return number if number > 10_000_000_000 else number * 1000
    if not isinstance(value, str) or not value:
        return None
    try:
        return int(datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp() * 1000)
    except ValueError:
        return None


def decimal_text(value: Any) -> str | None:
    if value is None:
        return None
    try:
        return format(Decimal(str(value)), "f")
    except (InvalidOperation, ValueError, TypeError):
        return None


def safe_error(error: BaseException) -> str:
    if isinstance(error, HttpStatusError):
        return str(error)
    if isinstance(error, InvalidStatus):
        status = getattr(getattr(error, "response", None), "status_code", "unknown")
        return f"InvalidStatus({status})"
    if isinstance(error, (ConnectionClosed, TimeoutError, URLError, OSError)):
        return error.__class__.__name__
    return error.__class__.__name__


def sanitize_kalshi_public(value: Mapping[str, Any]) -> dict[str, Any]:
    """Remove the two account-correlating fields possible on public book deltas."""
    sanitized = dict(value)
    message = sanitized.get("msg")
    if isinstance(message, Mapping):
        clean_message = dict(message)
        clean_message.pop("client_order_id", None)
        clean_message.pop("subaccount", None)
        sanitized["msg"] = clean_message
    return sanitized


def extract_reference_ids(value: Any) -> list[str]:
    """Extract WS IDs plus Kalshi's rules-text spelling without the underscore."""
    ids = set(extract_cf_benchmark_ids(value))

    def walk(node: Any) -> None:
        if isinstance(node, str):
            for asset in RULE_REFERENCE_RE.findall(node.upper()):
                ids.add(f"{asset}USD_RTI")
        elif isinstance(node, Mapping):
            for key, child in node.items():
                walk(key)
                walk(child)
        elif isinstance(node, (list, tuple, set)):
            for child in node:
                walk(child)

    walk(value)
    return sorted(ids)


@dataclass
class RuntimeState:
    started_unix_ms: int = field(default_factory=lambda: time.time_ns() // 1_000_000)
    series: dict[str, dict[str, Any]] = field(default_factory=dict)
    markets: dict[str, dict[str, Any]] = field(default_factory=dict)
    books: dict[str, KalshiOrderBookReconciler] = field(default_factory=dict)
    kalshi_tickers: dict[str, dict[str, Any]] = field(default_factory=dict)
    kalshi_trades: dict[str, dict[str, Any]] = field(default_factory=dict)
    references: dict[str, dict[str, Any]] = field(default_factory=dict)
    coinbase_spot: dict[str, dict[str, Any]] = field(default_factory=dict)
    kraken_spot: dict[str, dict[str, Any]] = field(default_factory=dict)
    coinbase_products: dict[str, str] = field(default_factory=dict)
    kraken_products: dict[str, str] = field(default_factory=dict)
    connections: dict[str, dict[str, Any]] = field(default_factory=dict)
    subscribed_tickers: set[str] = field(default_factory=set)
    subscription_revision: int = 0
    product_revision: int = 0
    records_written: int = 0
    bytes_written: int = 0
    last_record_unix_ms: int | None = None
    current_output_file: str | None = None
    kalshi_rest_429_total: int = 0
    kalshi_rest_requests_total: int = 0
    privacy_frames_rejected: int = 0
    book_gap_total: int = 0
    pruned_market_total: int = 0
    fatal_error: str | None = None
    health: str = "starting"

    def __post_init__(self) -> None:
        if not self.series:
            self.series = {
                ticker: {
                    "ticker": ticker,
                    "title": title,
                    "category": "Crypto",
                    "frequency": "fifteen_min",
                    "source": "built_in_recovery_catalog",
                }
                for ticker, title in DEFAULT_SERIES.items()
            }

    @property
    def reference_ids(self) -> set[str]:
        ids = set(REFERENCE_BY_ASSET.values())
        for market in self.markets.values():
            ids.update(extract_reference_ids(market))
        return ids

    def series_for(self, ticker: str, market: Mapping[str, Any] | None = None) -> str | None:
        return map_market_to_series(ticker, self.series, market=market)

    def merge_market(self, raw: Mapping[str, Any]) -> bool:
        ticker = raw.get("ticker") or raw.get("market_ticker")
        if not isinstance(ticker, str) or not ticker:
            return False
        series = self.series_for(ticker, raw)
        if series is None:
            return False
        normalized = dict(self.markets.get(ticker, {}))
        normalized.update(dict(raw))
        normalized["ticker"] = ticker
        normalized["series_ticker"] = series
        if "open_ts" in normalized and "open_time" not in normalized:
            normalized["open_time"] = normalized["open_ts"]
        if "close_ts" in normalized and "close_time" not in normalized:
            normalized["close_time"] = normalized["close_ts"]
        changed = normalized != self.markets.get(ticker)
        self.markets[ticker] = normalized
        self.books.setdefault(ticker, KalshiOrderBookReconciler(use_yes_price=True))
        if changed:
            self.subscription_revision += 1
        return changed

    def apply_lifecycle(self, message: Mapping[str, Any]) -> bool:
        ticker = message.get("market_ticker")
        if not isinstance(ticker, str) or self.series_for(ticker, message) is None:
            return False
        metadata = dict(message.get("additional_metadata") or {})
        metadata.update(dict(message))
        metadata["ticker"] = ticker
        event_type = message.get("event_type")
        if isinstance(event_type, str):
            metadata["lifecycle_status"] = event_type
            if event_type in {"settled", "determined"}:
                metadata["status"] = event_type
            elif event_type == "deactivated":
                metadata["status"] = "inactive"
            elif event_type == "activated":
                metadata["status"] = "active"
        return self.merge_market(metadata)

    def desired_tickers(self, now_ms: int | None = None) -> set[str]:
        now = time.time_ns() // 1_000_000 if now_ms is None else now_ms
        desired: set[str] = set()
        for ticker, market in self.markets.items():
            status = str(market.get("status") or market.get("lifecycle_status") or "")
            if status in {"settled", "finalized"}:
                continue
            close_ms = unix_ms_from_market(market.get("close_time") or market.get("close_ts"))
            if close_ms is not None and close_ms < now - 60_000:
                continue
            desired.add(ticker)
        return desired

    def active_markets(self, now_ms: int | None = None) -> list[dict[str, Any]]:
        now = time.time_ns() // 1_000_000 if now_ms is None else now_ms
        active: list[dict[str, Any]] = []
        for ticker in sorted(self.desired_tickers(now)):
            market = self.markets[ticker]
            status = str(market.get("status") or "active")
            if status in {"inactive", "settled", "finalized", "determined"}:
                continue
            open_ms = unix_ms_from_market(market.get("open_time") or market.get("open_ts"))
            close_ms = unix_ms_from_market(market.get("close_time") or market.get("close_ts"))
            if open_ms is not None and now < open_ms:
                continue
            if close_ms is not None and now >= close_ms:
                continue
            active.append(market)
        return active

    def prune_closed_markets(
        self,
        now_ms: int | None = None,
        retention_ms: int = 3_600_000,
    ) -> int:
        """Bound live memory while leaving append-only recordings untouched."""
        now = time.time_ns() // 1_000_000 if now_ms is None else now_ms
        expired: list[str] = []
        for ticker, market in self.markets.items():
            close_ms = unix_ms_from_market(market.get("close_time") or market.get("close_ts"))
            if close_ms is not None and close_ms < now - retention_ms:
                expired.append(ticker)
        for ticker in expired:
            self.markets.pop(ticker, None)
            self.books.pop(ticker, None)
            self.kalshi_tickers.pop(ticker, None)
            self.kalshi_trades.pop(ticker, None)
        if expired:
            self.pruned_market_total += len(expired)
            self.subscription_revision += 1
        return len(expired)

    def assets_for_market(self, market: Mapping[str, Any]) -> list[str]:
        assets: set[str] = set()
        for reference_id in extract_reference_ids(market):
            asset = asset_symbol_from_reference_id(reference_id)
            if asset:
                assets.add(asset.removeprefix("U_"))
        series = str(market.get("series_ticker") or "")
        if direct := DIRECT_ASSET_BY_SERIES.get(series):
            assets.add(direct)
        return sorted(assets)

    def reference_ids_for_market(self, market: Mapping[str, Any]) -> list[str]:
        ids = set(extract_reference_ids(market))
        series = str(market.get("series_ticker") or "")
        if asset := DIRECT_ASSET_BY_SERIES.get(series):
            ids.add(REFERENCE_BY_ASSET[asset])
        return sorted(ids)

    def set_connection(self, source: str, status: str, **fields: Any) -> None:
        update = dict(self.connections.get(source, {}))
        update.update(fields)
        update["status"] = status
        update["updated_unix_ms"] = time.time_ns() // 1_000_000
        self.connections[source] = update


class RecordEmitter:
    def __init__(self, queue: asyncio.Queue[dict[str, Any]]) -> None:
        self.queue = queue
        self.sequence = 0

    async def emit(
        self,
        *,
        kind: str,
        source: str,
        stream: str,
        payload: Any,
        market_ticker: str | None = None,
        series_ticker: str | None = None,
    ) -> None:
        self.sequence += 1
        received_ms = time.time_ns() // 1_000_000
        record: dict[str, Any] = {
            "schema": SCHEMA,
            "record_sequence": self.sequence,
            "kind": kind,
            "source": source,
            "stream": stream,
            "received_unix_ms": received_ms,
            "received_utc": utc_now_text(received_ms),
            "received_monotonic_ns": time.monotonic_ns(),
            "payload": payload,
        }
        if market_ticker:
            record["market_ticker"] = market_ticker
        if series_ticker:
            record["series_ticker"] = series_ticker
        await self.queue.put(record)


class JsonlWriter:
    def __init__(
        self,
        settings: Settings,
        state: RuntimeState,
        queue: asyncio.Queue[dict[str, Any]],
    ) -> None:
        self.settings = settings
        self.state = state
        self.queue = queue
        self.handle: Any = None
        self.opened_bucket: int | None = None
        self.opened_size = 0

    def _open_output(self, received_ms: int) -> None:
        current_free = shutil.disk_usage(self.settings.recording_dir).free
        if current_free < self.settings.minimum_free_bytes:
            raise RecorderError("free-space safety floor reached")
        dt = datetime.fromtimestamp(received_ms / 1000, UTC)
        day_dir = self.settings.recording_dir / dt.strftime("%Y-%m-%d")
        day_dir.mkdir(parents=True, exist_ok=True)
        bucket = int(received_ms / (self.settings.rotation_seconds * 1000))
        stem = dt.strftime("%H00")
        part = 0
        while True:
            suffix = "" if part == 0 else f"-{part:03d}"
            path = day_dir / f"{stem}{suffix}.jsonl"
            size = path.stat().st_size if path.exists() else 0
            if size < self.settings.rotation_max_bytes:
                break
            part += 1
        self.handle = path.open("a", encoding="utf-8", buffering=1024 * 1024)
        self.opened_bucket = bucket
        self.opened_size = size
        self.state.current_output_file = str(path)
        if size == 0:
            header = {
                "schema": SCHEMA,
                "kind": "file_header",
                "created_unix_ms": received_ms,
                "created_utc": utc_now_text(received_ms),
                "private_account_recording": False,
                "format": "append-only-jsonl",
            }
            line = json.dumps(header, sort_keys=True, separators=(",", ":")) + "\n"
            self.handle.write(line)
            self.opened_size += len(line.encode("utf-8"))

    def _must_rotate(self, record_ms: int, line_size: int) -> bool:
        bucket = int(record_ms / (self.settings.rotation_seconds * 1000))
        return (
            self.handle is None
            or bucket != self.opened_bucket
            or self.opened_size + line_size > self.settings.rotation_max_bytes
        )

    async def run(self, stop: asyncio.Event) -> None:
        self.settings.recording_dir.mkdir(parents=True, exist_ok=True)
        last_flush = time.monotonic()
        last_space_check = 0.0
        try:
            while not stop.is_set() or not self.queue.empty():
                try:
                    record = await asyncio.wait_for(
                        self.queue.get(), timeout=self.settings.flush_interval_seconds
                    )
                except TimeoutError:
                    if self.handle is not None:
                        self.handle.flush()
                    last_flush = time.monotonic()
                    continue
                line = json.dumps(
                    record,
                    sort_keys=True,
                    separators=(",", ":"),
                    ensure_ascii=False,
                    default=str,
                ) + "\n"
                encoded_size = len(line.encode("utf-8"))
                record_ms = int(record["received_unix_ms"])
                if self._must_rotate(record_ms, encoded_size):
                    if self.handle is not None:
                        self.handle.flush()
                        self.handle.close()
                    self._open_output(record_ms)
                assert self.handle is not None
                self.handle.write(line)
                self.opened_size += encoded_size
                self.state.records_written += 1
                self.state.bytes_written += encoded_size
                self.state.last_record_unix_ms = record_ms
                self.queue.task_done()
                now = time.monotonic()
                if now - last_flush >= self.settings.flush_interval_seconds:
                    self.handle.flush()
                    last_flush = now
                if now - last_space_check >= 60:
                    if shutil.disk_usage(self.settings.recording_dir).free < self.settings.minimum_free_bytes:
                        raise RecorderError("free-space safety floor reached")
                    last_space_check = now
        finally:
            if self.handle is not None:
                self.handle.flush()
                self.handle.close()


class ThrottledKalshiRest:
    def __init__(self, settings: Settings, state: RuntimeState) -> None:
        self.settings = settings
        self.state = state
        self.lock = asyncio.Lock()
        self.next_allowed = 0.0
        self.backoff_until = 0.0
        self.consecutive_429 = 0

    @staticmethod
    def _blocking_get(url: str) -> Any:
        request = Request(
            url,
            headers={"User-Agent": "all-kalshi-15m-read-only-recorder/1"},
            method="GET",
        )
        try:
            with urlopen(request, timeout=20) as response:  # noqa: S310 - fixed HTTPS hosts
                return json.loads(response.read())
        except HTTPError as error:
            raise HttpStatusError(error.code, url.split("?", 1)[0]) from None

    async def get(self, path: str, query: Mapping[str, Any]) -> Any:
        async with self.lock:
            wait_for = max(self.next_allowed, self.backoff_until) - time.monotonic()
            if wait_for > 0:
                await asyncio.sleep(wait_for)
            url = f"{self.settings.rest_base}{path}?{urlencode(query)}"
            self.next_allowed = time.monotonic() + self.settings.rest_minimum_interval_seconds
            self.state.kalshi_rest_requests_total += 1
            try:
                value = await asyncio.to_thread(self._blocking_get, url)
            except HttpStatusError as error:
                if error.status == 429:
                    self.state.kalshi_rest_429_total += 1
                    self.consecutive_429 += 1
                    delay = min(
                        self.settings.rest_429_backoff_seconds
                        * (2 ** (self.consecutive_429 - 1)),
                        self.settings.rest_maximum_backoff_seconds,
                    )
                    self.backoff_until = time.monotonic() + delay
                raise
            self.consecutive_429 = 0
            return value


def blocking_public_json(url: str) -> Any:
    request = Request(
        url,
        headers={"User-Agent": "all-kalshi-15m-read-only-recorder/1"},
        method="GET",
    )
    with urlopen(request, timeout=20) as response:  # noqa: S310 - config is validated
        return json.loads(response.read())


def normalize_series_payload(payload: Any) -> dict[str, dict[str, Any]]:
    selected = select_fifteen_min_crypto_series(payload)
    result: dict[str, dict[str, Any]] = {}
    for series in selected:
        ticker = series.get("ticker")
        if isinstance(ticker, str) and ticker:
            result[ticker] = dict(series)
    return result


async def discovery_loop(
    settings: Settings,
    state: RuntimeState,
    rest: ThrottledKalshiRest,
    emitter: RecordEmitter,
    stop: asyncio.Event,
    logger: logging.Logger,
) -> None:
    series_cache = settings.runtime_dir / "series_catalog.json"
    market_cache = settings.runtime_dir / "market_catalog.json"
    cached_series = read_json_if_present(series_cache)
    if isinstance(cached_series, Mapping):
        normalized = normalize_series_payload(cached_series)
        if normalized:
            state.series.update(normalized)
    cached_markets = read_json_if_present(market_cache)
    if isinstance(cached_markets, list):
        for market in cached_markets:
            if isinstance(market, Mapping):
                state.merge_market(market)

    last_series_refresh = 0.0
    while not stop.is_set():
        state.prune_closed_markets()
        now = time.monotonic()
        if now - last_series_refresh >= settings.series_refresh_seconds or last_series_refresh == 0:
            try:
                payload = await rest.get(
                    "/series",
                    {"category": "Crypto", "include_product_metadata": "true"},
                )
                selected = normalize_series_payload(payload)
                if selected:
                    state.series.update(selected)
                    atomic_json(series_cache, {"series": list(selected.values())})
                    await emitter.emit(
                        kind="discovery",
                        source="kalshi-public-rest",
                        stream="series",
                        payload={"series_count": len(selected), "tickers": sorted(selected)},
                    )
                last_series_refresh = now
            except (RecorderError, URLError, TimeoutError, OSError) as error:
                logger.warning("series discovery deferred: %s", safe_error(error))
                await emitter.emit(
                    kind="source_error",
                    source="kalshi-public-rest",
                    stream="series",
                    payload={"error": safe_error(error)},
                )

        sweep_started = time.monotonic()
        successful_series: set[str] = set()
        for series_ticker in sorted(state.series):
            if stop.is_set():
                break
            try:
                payload = await rest.get(
                    "/markets",
                    {
                        "series_ticker": series_ticker,
                        "status": "open",
                        "limit": 1000,
                    },
                )
                markets = payload.get("markets") if isinstance(payload, Mapping) else None
                if not isinstance(markets, list):
                    raise RecorderError("Kalshi markets response omitted markets")
                selected_markets: list[dict[str, Any]] = []
                for market in markets:
                    if not isinstance(market, Mapping):
                        continue
                    normalized = dict(market)
                    normalized["series_ticker"] = series_ticker
                    if state.merge_market(normalized):
                        selected_markets.append(normalized)
                    elif normalized.get("ticker") in state.markets:
                        selected_markets.append(normalized)
                successful_series.add(series_ticker)
                await emitter.emit(
                    kind="discovery",
                    source="kalshi-public-rest",
                    stream="active-markets",
                    payload={
                        "series_ticker": series_ticker,
                        "market_count": len(selected_markets),
                        "tickers": sorted(
                            str(market["ticker"])
                            for market in selected_markets
                            if isinstance(market.get("ticker"), str)
                        ),
                        "requests_for_series": 1,
                    },
                    series_ticker=series_ticker,
                )
            except (RecorderError, URLError, TimeoutError, OSError) as error:
                logger.warning(
                    "market discovery for %s deferred: %s",
                    series_ticker,
                    safe_error(error),
                )
                await emitter.emit(
                    kind="source_error",
                    source="kalshi-public-rest",
                    stream="active-markets",
                    payload={
                        "series_ticker": series_ticker,
                        "error": safe_error(error),
                    },
                    series_ticker=series_ticker,
                )

        if successful_series:
            cached = [
                state.markets[ticker]
                for ticker in sorted(state.desired_tickers())
            ]
            if cached:
                atomic_json(market_cache, cached)

        remaining = max(
            0.0,
            settings.market_refresh_seconds - (time.monotonic() - sweep_started),
        )
        await stopped_sleep(stop, remaining)


async def refresh_spot_products(
    settings: Settings,
    state: RuntimeState,
    emitter: RecordEmitter,
    logger: logging.Logger,
) -> None:
    candidates = set(settings.candidate_assets)

    async def coinbase() -> dict[str, str]:
        payload = await asyncio.to_thread(blocking_public_json, settings.coinbase_products_url)
        result: dict[str, str] = {}
        if isinstance(payload, list):
            for product in payload:
                if not isinstance(product, Mapping):
                    continue
                asset = product.get("base_currency")
                product_id = product.get("id")
                if (
                    isinstance(asset, str)
                    and asset.upper() in candidates
                    and product.get("quote_currency") == "USD"
                    and isinstance(product_id, str)
                    and product.get("status") in {None, "online"}
                ):
                    result[product_id] = asset.upper()
        return result

    async def kraken() -> dict[str, str]:
        payload = await asyncio.to_thread(blocking_public_json, settings.kraken_products_url)
        pairs = payload.get("result") if isinstance(payload, Mapping) else None
        result: dict[str, str] = {}
        if isinstance(pairs, Mapping):
            for product in pairs.values():
                if not isinstance(product, Mapping) or product.get("status") not in {None, "online"}:
                    continue
                wsname = product.get("wsname")
                if not isinstance(wsname, str) or not wsname.endswith("/USD"):
                    continue
                base = wsname.split("/", 1)[0].upper()
                asset = KRAKEN_ASSET_ALIASES.get(base, base)
                if asset in candidates:
                    # Kraken WebSocket v2 uses BTC/DOGE even though the REST
                    # AssetPairs catalog still returns legacy XBT/XDG names.
                    websocket_name = f"{asset}/USD"
                    result[websocket_name] = asset
        return result

    results = await asyncio.gather(coinbase(), kraken(), return_exceptions=True)
    coinbase_result, kraken_result = results
    if isinstance(coinbase_result, dict) and coinbase_result:
        state.coinbase_products = coinbase_result
    else:
        logger.warning("Coinbase product discovery unavailable; using safe known products")
        state.coinbase_products = {
            product: asset
            for asset in sorted(candidates)
            if (product := coinbase_product_id(asset)) is not None
        }
    if isinstance(kraken_result, dict) and kraken_result:
        state.kraken_products = kraken_result
    else:
        logger.warning("Kraken product discovery unavailable; using safe known products")
        state.kraken_products = {
            product: asset
            for asset in sorted(candidates)
            if (product := kraken_symbol(asset)) is not None
        }
    state.product_revision += 1
    await emitter.emit(
        kind="discovery",
        source="public-spot-rest",
        stream="products",
        payload={
            "coinbase_products": sorted(state.coinbase_products),
            "kraken_products": sorted(state.kraken_products),
            "candidate_assets": sorted(candidates),
        },
    )


def kalshi_auth_headers(settings: Settings) -> dict[str, str]:
    key_metadata = settings.key_id_file.read_text(encoding="utf-8").strip()
    if settings.key_id_file.suffix == ".json":
        try:
            parsed_metadata = json.loads(key_metadata)
        except json.JSONDecodeError as error:
            raise RecorderError("Kalshi read credential metadata is invalid") from error
        key_id = parsed_metadata.get("key_id") or parsed_metadata.get("api_key_id")
    else:
        key_id = key_metadata
    if not isinstance(key_id, str):
        raise RecorderError("Kalshi read credential metadata omitted the key ID")
    key_id = key_id.strip()
    if not KEY_ID_RE.fullmatch(key_id):
        raise RecorderError("Kalshi read key ID has an invalid format")
    timestamp = str(time.time_ns() // 1_000_000)
    signing_message = f"{timestamp}GET{WS_SIGNING_PATH}".encode()
    command = [
        "/usr/bin/openssl",
        "dgst",
        "-sha256",
        "-sign",
        str(settings.private_key_file),
        "-sigopt",
        "rsa_padding_mode:pss",
        "-sigopt",
        "rsa_pss_saltlen:digest",
    ]
    result = subprocess.run(
        command,
        input=signing_message,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        check=False,
        timeout=10,
    )
    if result.returncode != 0 or not result.stdout:
        raise RecorderError("Kalshi WebSocket request signing failed")
    return {
        "KALSHI-ACCESS-KEY": key_id,
        "KALSHI-ACCESS-TIMESTAMP": timestamp,
        "KALSHI-ACCESS-SIGNATURE": base64.b64encode(result.stdout).decode("ascii"),
    }


async def stopped_sleep(stop: asyncio.Event, seconds: float) -> None:
    try:
        await asyncio.wait_for(stop.wait(), timeout=seconds)
    except TimeoutError:
        pass


async def kalshi_loop(
    settings: Settings,
    state: RuntimeState,
    emitter: RecordEmitter,
    stop: asyncio.Event,
    logger: logging.Logger,
) -> None:
    backoff = 1.0
    while not stop.is_set():
        initial_tickers = sorted(state.desired_tickers())
        try:
            headers = await asyncio.to_thread(kalshi_auth_headers, settings)
            async with connect(
                settings.kalshi_ws,
                additional_headers=headers,
                ping_interval=20,
                ping_timeout=20,
                close_timeout=5,
                max_size=16 * 1024 * 1024,
                max_queue=4096,
                compression=None,
            ) as websocket:
                command_id = 1
                for message in (
                    ([build_orderbook_subscribe(initial_tickers, msg_id=command_id)] if initial_tickers else [])
                    + ([build_ticker_subscribe(initial_tickers, msg_id=command_id + 1)] if initial_tickers else [])
                    + ([build_trade_subscribe(initial_tickers, msg_id=command_id + 2)] if initial_tickers else [])
                    + [build_lifecycle_subscribe(msg_id=command_id + 3)]
                    + [build_cfbenchmarks_subscribe(["all"], msg_id=command_id + 4)]
                ):
                    await websocket.send(json.dumps(message, separators=(",", ":")))
                command_id += 10
                channel_sids: dict[str, int] = {}
                orderbook_last_seq: dict[int, int] = {}
                state.subscribed_tickers = set(initial_tickers)
                connected_revision = state.subscription_revision
                state.set_connection(
                    "kalshi",
                    "connected",
                    connection_count=1,
                    subscribed_market_count=len(initial_tickers),
                )
                await emitter.emit(
                    kind="connection",
                    source="kalshi",
                    stream="websocket",
                    payload={
                        "status": "connected",
                        "connection_count": 1,
                        "subscribed_market_count": len(initial_tickers),
                        "private_channels": False,
                        "reference_subscription": "all-filtered-locally",
                    },
                )
                backoff = 1.0

                while not stop.is_set():
                    if state.subscription_revision != connected_revision:
                        desired = state.desired_tickers()
                        additions = sorted(desired - state.subscribed_tickers)
                        deletions = sorted(state.subscribed_tickers - desired)
                        channel_builders = {
                            "orderbook_delta": build_orderbook_subscribe,
                            "ticker": build_ticker_subscribe,
                            "trade": build_trade_subscribe,
                        }
                        for channel, subscribe_builder in channel_builders.items():
                            sid = channel_sids.get(channel)
                            if not sid:
                                if desired:
                                    command_id += 1
                                    message = subscribe_builder(
                                        sorted(desired), msg_id=command_id
                                    )
                                    await websocket.send(
                                        json.dumps(message, separators=(",", ":"))
                                    )
                                continue
                            if additions:
                                command_id += 1
                                message = build_update_subscription(
                                    sid=sid,
                                    action="add_markets",
                                    market_tickers=additions,
                                    msg_id=command_id,
                                )
                                await websocket.send(json.dumps(message, separators=(",", ":")))
                            if deletions:
                                command_id += 1
                                message = build_update_subscription(
                                    sid=sid,
                                    action="delete_markets",
                                    market_tickers=deletions,
                                    msg_id=command_id,
                                )
                                await websocket.send(json.dumps(message, separators=(",", ":")))
                        state.subscribed_tickers = desired
                        connected_revision = state.subscription_revision
                        state.set_connection(
                            "kalshi",
                            "connected",
                            subscribed_market_count=len(desired),
                        )

                    try:
                        raw_message = await asyncio.wait_for(websocket.recv(), timeout=1)
                    except TimeoutError:
                        continue
                    if isinstance(raw_message, bytes):
                        raw_message = raw_message.decode("utf-8", errors="strict")
                    try:
                        decoded = json.loads(raw_message)
                    except (json.JSONDecodeError, UnicodeDecodeError):
                        continue
                    if not isinstance(decoded, Mapping):
                        continue
                    message_type = decoded.get("type")
                    if message_type in PRIVATE_INBOUND_TYPES:
                        state.privacy_frames_rejected += 1
                        logger.error("rejected unexpected private Kalshi frame type")
                        continue
                    if message_type not in PUBLIC_KALSHI_TYPES:
                        continue
                    clean = sanitize_kalshi_public(decoded)
                    message = clean.get("msg")
                    message = message if isinstance(message, Mapping) else {}
                    ticker = message.get("market_ticker") or message.get("ticker")
                    ticker = ticker if isinstance(ticker, str) else None
                    series = state.series_for(ticker, message) if ticker else None

                    if message_type == "subscribed":
                        channel = message.get("channel")
                        sid = message.get("sid")
                        if isinstance(channel, str) and isinstance(sid, int):
                            channel_sids[channel] = sid
                    elif message_type == "market_lifecycle_v2":
                        if state.apply_lifecycle(message):
                            ticker = str(message["market_ticker"])
                            series = state.series_for(ticker, message)
                    elif message_type == "event_lifecycle":
                        event_series = message.get("series_ticker")
                        if event_series not in state.series:
                            continue
                    elif ticker and series is None and message_type in {
                        "orderbook_snapshot",
                        "orderbook_delta",
                        "ticker",
                        "trade",
                    }:
                        continue

                    sid = clean.get("sid")
                    seq = clean.get("seq")
                    orderbook_sid = channel_sids.get("orderbook_delta")
                    if (
                        isinstance(sid, int)
                        and isinstance(seq, int)
                        and sid == orderbook_sid
                        and message_type in {"orderbook_snapshot", "orderbook_delta", "ok"}
                    ):
                        previous = orderbook_last_seq.get(sid)
                        if previous is not None and seq == previous:
                            continue
                        if previous is not None and seq != previous + 1:
                            state.book_gap_total += 1
                            for book in state.books.values():
                                book.valid = False
                                book.invalid_reason = "subscription sequence gap"
                            if state.subscribed_tickers:
                                command_id += 1
                                recovery = build_update_subscription(
                                    sid=sid,
                                    action="get_snapshot",
                                    market_tickers=sorted(state.subscribed_tickers),
                                    msg_id=command_id,
                                )
                                await websocket.send(
                                    json.dumps(recovery, separators=(",", ":"))
                                )
                        orderbook_last_seq[sid] = seq

                    if message_type in {"orderbook_snapshot", "orderbook_delta"} and ticker:
                        book = state.books.setdefault(
                            ticker, KalshiOrderBookReconciler(use_yes_price=True)
                        )
                        if message_type == "orderbook_snapshot":
                            book.apply(clean)
                        elif book.valid:
                            synthetic = dict(clean)
                            synthetic["seq"] = (book.last_seq or 0) + 1
                            book.apply(synthetic)
                    elif message_type == "ticker" and ticker:
                        state.kalshi_tickers[ticker] = {
                            "received_unix_ms": time.time_ns() // 1_000_000,
                            "value": dict(message),
                        }
                    elif message_type == "trade" and ticker:
                        state.kalshi_trades[ticker] = {
                            "received_unix_ms": time.time_ns() // 1_000_000,
                            "value": dict(message),
                        }
                    elif message_type == "cfbenchmarks_value":
                        index_id = message.get("index_id")
                        if not isinstance(index_id, str) or index_id not in state.reference_ids:
                            continue
                        state.references[index_id] = {
                            "received_unix_ms": time.time_ns() // 1_000_000,
                            "value": dict(message),
                        }

                    state.set_connection("kalshi", "connected", last_frame_unix_ms=time.time_ns() // 1_000_000)
                    await emitter.emit(
                        kind="stream_event",
                        source="kalshi",
                        stream=str(message_type),
                        payload=clean,
                        market_ticker=ticker,
                        series_ticker=series,
                    )
                    if message_type == "error":
                        raise RecorderError("Kalshi WebSocket protocol error")
        except (WebSocketException, RecorderError, OSError, TimeoutError) as error:
            state.set_connection("kalshi", "reconnecting", error=safe_error(error))
            logger.warning("Kalshi stream reconnecting: %s", safe_error(error))
            await emitter.emit(
                kind="connection",
                source="kalshi",
                stream="websocket",
                payload={"status": "reconnecting", "error": safe_error(error)},
            )
            await stopped_sleep(stop, backoff)
            backoff = min(backoff * 2, 60)


def signed_decimal(side: Any, quantity: Any, *, positive_side: str) -> str:
    try:
        value = Decimal(str(quantity))
    except (InvalidOperation, TypeError, ValueError):
        return "0"
    if side != positive_side:
        value = -value
    return format(value, "f")


async def coinbase_loop(
    settings: Settings,
    state: RuntimeState,
    emitter: RecordEmitter,
    stop: asyncio.Event,
    logger: logging.Logger,
) -> None:
    backoff = 1.0
    last_heartbeat_record = 0.0
    while not stop.is_set():
        products = sorted(state.coinbase_products)
        if not products:
            await stopped_sleep(stop, 2)
            continue
        revision = state.product_revision
        try:
            async with connect(
                settings.coinbase_ws,
                ping_interval=20,
                ping_timeout=20,
                close_timeout=5,
                max_size=4 * 1024 * 1024,
                max_queue=4096,
                compression=None,
            ) as websocket:
                subscription = {
                    "type": "subscribe",
                    "product_ids": products,
                    "channels": ["ticker", "heartbeat"],
                }
                await websocket.send(json.dumps(subscription, separators=(",", ":")))
                state.set_connection("coinbase", "connected", connection_count=1, products=products)
                backoff = 1.0
                async for raw_message in websocket:
                    if stop.is_set() or state.product_revision != revision:
                        break
                    if isinstance(raw_message, bytes):
                        raw_message = raw_message.decode("utf-8", errors="strict")
                    try:
                        decoded = json.loads(raw_message)
                    except (json.JSONDecodeError, UnicodeDecodeError):
                        continue
                    if not isinstance(decoded, Mapping):
                        continue
                    message_type = decoded.get("type")
                    product = decoded.get("product_id")
                    asset = state.coinbase_products.get(product) if isinstance(product, str) else None
                    if message_type == "ticker" and asset:
                        normalized = {
                            "product": product,
                            "price": decimal_text(decoded.get("price")),
                            "bid": decimal_text(decoded.get("best_bid")),
                            "ask": decimal_text(decoded.get("best_ask")),
                            "signed_flow": signed_decimal(
                                decoded.get("side"), decoded.get("last_size"), positive_side="sell"
                            ),
                            "source_time": decoded.get("time"),
                            "received_unix_ms": time.time_ns() // 1_000_000,
                        }
                        state.coinbase_spot[asset] = normalized
                        await emitter.emit(
                            kind="stream_event",
                            source="coinbase-spot",
                            stream="ticker",
                            payload=dict(decoded),
                        )
                    elif message_type == "heartbeat":
                        if time.monotonic() - last_heartbeat_record >= 60:
                            await emitter.emit(
                                kind="stream_event",
                                source="coinbase-spot",
                                stream="heartbeat",
                                payload={"product_id": product, "time": decoded.get("time")},
                            )
                            last_heartbeat_record = time.monotonic()
                    elif message_type == "error":
                        raise RecorderError("Coinbase subscription error")
                    state.set_connection(
                        "coinbase", "connected", last_frame_unix_ms=time.time_ns() // 1_000_000
                    )
        except (WebSocketException, RecorderError, OSError, TimeoutError) as error:
            state.set_connection("coinbase", "reconnecting", error=safe_error(error))
            logger.warning("Coinbase stream reconnecting: %s", safe_error(error))
            await stopped_sleep(stop, backoff)
            backoff = min(backoff * 2, 60)


async def kraken_loop(
    settings: Settings,
    state: RuntimeState,
    emitter: RecordEmitter,
    stop: asyncio.Event,
    logger: logging.Logger,
) -> None:
    backoff = 1.0
    last_heartbeat_record = 0.0
    while not stop.is_set():
        products = sorted(state.kraken_products)
        if not products:
            await stopped_sleep(stop, 2)
            continue
        revision = state.product_revision
        try:
            async with connect(
                settings.kraken_ws,
                ping_interval=20,
                ping_timeout=20,
                close_timeout=5,
                max_size=4 * 1024 * 1024,
                max_queue=4096,
                compression=None,
            ) as websocket:
                subscriptions = [
                    {
                        "method": "subscribe",
                        "params": {
                            "channel": "ticker",
                            "symbol": products,
                            "event_trigger": "bbo",
                            "snapshot": True,
                        },
                        "req_id": 1,
                    },
                    {
                        "method": "subscribe",
                        "params": {"channel": "trade", "symbol": products, "snapshot": False},
                        "req_id": 2,
                    },
                ]
                for subscription in subscriptions:
                    await websocket.send(json.dumps(subscription, separators=(",", ":")))
                state.set_connection("kraken", "connected", connection_count=1, products=products)
                backoff = 1.0
                async for raw_message in websocket:
                    if stop.is_set() or state.product_revision != revision:
                        break
                    if isinstance(raw_message, bytes):
                        raw_message = raw_message.decode("utf-8", errors="strict")
                    try:
                        decoded = json.loads(raw_message)
                    except (json.JSONDecodeError, UnicodeDecodeError):
                        continue
                    if not isinstance(decoded, Mapping):
                        continue
                    channel = decoded.get("channel")
                    if channel in {"ticker", "trade"}:
                        rows = decoded.get("data")
                        if not isinstance(rows, list):
                            continue
                        for row in rows:
                            if not isinstance(row, Mapping):
                                continue
                            product = row.get("symbol")
                            asset = state.kraken_products.get(product) if isinstance(product, str) else None
                            if not asset:
                                continue
                            previous = dict(state.kraken_spot.get(asset, {}))
                            previous.update(
                                {
                                    "product": product,
                                    "received_unix_ms": time.time_ns() // 1_000_000,
                                }
                            )
                            if channel == "ticker":
                                previous.update(
                                    {
                                        "price": decimal_text(row.get("last")),
                                        "bid": decimal_text(row.get("bid")),
                                        "ask": decimal_text(row.get("ask")),
                                        "source_time": row.get("timestamp"),
                                    }
                                )
                            else:
                                previous.update(
                                    {
                                        "price": decimal_text(row.get("price")),
                                        "signed_flow": signed_decimal(
                                            row.get("side"), row.get("qty"), positive_side="buy"
                                        ),
                                        "source_time": row.get("timestamp"),
                                    }
                                )
                            state.kraken_spot[asset] = previous
                        await emitter.emit(
                            kind="stream_event",
                            source="kraken-spot",
                            stream=str(channel),
                            payload=dict(decoded),
                        )
                    elif channel == "heartbeat":
                        if time.monotonic() - last_heartbeat_record >= 60:
                            await emitter.emit(
                                kind="stream_event",
                                source="kraken-spot",
                                stream="heartbeat",
                                payload={"channel": "heartbeat"},
                            )
                            last_heartbeat_record = time.monotonic()
                    elif decoded.get("success") is False:
                        detail = str(decoded.get("error") or "subscription rejected")[:200]
                        logger.warning("Kraken subscription rejected: %s", detail)
                        await emitter.emit(
                            kind="source_error",
                            source="kraken-spot",
                            stream="subscription",
                            payload={"error": detail, "req_id": decoded.get("req_id")},
                        )
                        raise RecorderError("Kraken subscription error")
                    state.set_connection(
                        "kraken", "connected", last_frame_unix_ms=time.time_ns() // 1_000_000
                    )
        except (WebSocketException, RecorderError, OSError, TimeoutError) as error:
            state.set_connection("kraken", "reconnecting", error=safe_error(error))
            logger.warning("Kraken stream reconnecting: %s", safe_error(error))
            await stopped_sleep(stop, backoff)
            backoff = min(backoff * 2, 60)


def fresh(value: Mapping[str, Any] | None, now_ms: int, maximum_age_ms: int = 15_000) -> bool:
    if not value:
        return False
    received = value.get("received_unix_ms")
    return isinstance(received, int) and 0 <= now_ms - received <= maximum_age_ms


def evaluation_sample(state: RuntimeState, market: Mapping[str, Any], now_ms: int) -> dict[str, Any]:
    ticker = str(market["ticker"])
    series = str(market["series_ticker"])
    assets = state.assets_for_market(market)
    reference_ids = state.reference_ids_for_market(market)
    coinbase_values = {asset: state.coinbase_spot.get(asset) for asset in assets}
    kraken_values = {asset: state.kraken_spot.get(asset) for asset in assets}
    reference_values = {index_id: state.references.get(index_id) for index_id in reference_ids}
    book = state.books.get(ticker)
    book_top = book.top_of_book() if book else {}
    close_ms = unix_ms_from_market(market.get("close_time") or market.get("close_ts"))
    kalshi_ticker = state.kalshi_tickers.get(ticker)

    coinbase_ready = bool(assets) and all(fresh(coinbase_values.get(asset), now_ms) for asset in assets)
    kraken_supported = [asset for asset in assets if asset in state.kraken_products.values()]
    kraken_ready = bool(kraken_supported) and all(
        fresh(kraken_values.get(asset), now_ms) for asset in kraken_supported
    )
    reference_ready = bool(reference_ids) and all(
        fresh(reference_values.get(index_id), now_ms, 10_000) for index_id in reference_ids
    )
    kalshi_ready = bool(book and book.valid) and state.connections.get("kalshi", {}).get("status") == "connected"

    return {
        "ticker": ticker,
        "series_ticker": series,
        "event_ticker": market.get("event_ticker"),
        "title": market.get("title"),
        "assets": assets,
        "reference_ids": reference_ids,
        "open_unix_ms": unix_ms_from_market(market.get("open_time") or market.get("open_ts")),
        "close_unix_ms": close_ms,
        "time_to_close_ms": None if close_ms is None else max(0, close_ms - now_ms),
        "strike": market.get("custom_strike") or market.get("floor_strike"),
        "book": {
            "valid": bool(book and book.valid),
            "invalid_reason": book.invalid_reason if book else "not_subscribed",
            "sequence": book.last_seq if book else None,
            "yes_bid_dollars": decimal_text(book_top.get("yes_bid")),
            "yes_bid_quantity_fp": decimal_text(book_top.get("yes_bid_qty")),
            "yes_ask_dollars": decimal_text(book_top.get("yes_ask")),
            "yes_ask_quantity_fp": decimal_text(book_top.get("yes_ask_qty")),
            "yes_bid_level_count": len(book.yes_bids) if book else 0,
            "yes_ask_level_count": len(book.yes_asks) if book else 0,
        },
        "kalshi_ticker": kalshi_ticker,
        "kalshi_last_trade": state.kalshi_trades.get(ticker),
        "source_statuses": {
            "kalshi-active-market": "ready" if kalshi_ready else "connecting",
            "kalshi-private-account": "disabled_isolation",
            "coinbase-spot": "ready" if coinbase_ready else "partial_or_stale",
            "kraken-spot": "ready" if kraken_ready else "partial_or_unsupported",
            "settlement-reference-state": "ready" if reference_ready else "connecting",
        },
        "source_values": {
            "kalshi-active-market": {
                "kind": "kalshi_book",
                "value": {"book": {key: decimal_text(value) for key, value in book_top.items()}},
            },
            "kalshi-private-account": {"kind": "disabled_isolation"},
            "coinbase-spot": {"kind": "spot_by_asset", "value": coinbase_values},
            "kraken-spot": {"kind": "spot_by_asset", "value": kraken_values},
            "settlement-reference-state": {
                "kind": "reference_by_index",
                "value": reference_values,
            },
        },
    }


async def sample_loop(
    settings: Settings,
    state: RuntimeState,
    emitter: RecordEmitter,
    stop: asyncio.Event,
) -> None:
    interval = settings.sample_interval_ms / 1000
    while not stop.is_set():
        started = time.monotonic()
        now_ms = time.time_ns() // 1_000_000
        for market in state.active_markets(now_ms):
            sample = evaluation_sample(state, market, now_ms)
            await emitter.emit(
                kind="evaluation_sample",
                source="synchronized-evaluation-view",
                stream="one-second-sample",
                payload=sample,
                market_ticker=str(market["ticker"]),
                series_ticker=str(market["series_ticker"]),
            )
        await stopped_sleep(stop, max(0.01, interval - (time.monotonic() - started)))


def status_document(settings: Settings, state: RuntimeState, queue_size: int) -> dict[str, Any]:
    now_ms = time.time_ns() // 1_000_000
    active = state.active_markets(now_ms)
    connected = {
        source: details.get("status") == "connected"
        for source, details in state.connections.items()
    }
    health = state.health
    if state.fatal_error:
        health = "faulted"
    elif state.health == "stopped":
        health = "stopped"
    elif all(connected.get(source, False) for source in ("kalshi", "coinbase", "kraken")):
        health = "recording"
    elif state.records_written:
        health = "degraded"
    disk_path = settings.recording_dir if settings.recording_dir.exists() else settings.project_root
    return {
        "schema": SCHEMA,
        "health": health,
        "pid": os.getpid(),
        "started_unix_ms": state.started_unix_ms,
        "started_utc": utc_now_text(state.started_unix_ms),
        "updated_unix_ms": now_ms,
        "updated_utc": utc_now_text(now_ms),
        "records_written": state.records_written,
        "bytes_written": state.bytes_written,
        "last_record_unix_ms": state.last_record_unix_ms,
        "last_record_utc": utc_now_text(state.last_record_unix_ms) if state.last_record_unix_ms else None,
        "current_output_file": state.current_output_file,
        "series_count": len(state.series),
        "series_tickers": sorted(state.series),
        "active_market_count": len(active),
        "active_market_tickers": sorted(str(market["ticker"]) for market in active),
        "subscribed_market_count": len(state.subscribed_tickers),
        "reference_ids": sorted(state.reference_ids),
        "connections": state.connections,
        "connection_count": sum(1 for value in connected.values() if value),
        "queue_size": queue_size,
        "kalshi_rest_requests_total": state.kalshi_rest_requests_total,
        "kalshi_rest_429_total": state.kalshi_rest_429_total,
        "privacy_frames_rejected": state.privacy_frames_rejected,
        "private_account_recording": False,
        "book_gap_total": state.book_gap_total,
        "pruned_market_total": state.pruned_market_total,
        "fatal_error": state.fatal_error,
        "minimum_free_gib": settings.minimum_free_bytes // 1024**3,
        "free_bytes": shutil.disk_usage(disk_path).free,
    }


async def status_loop(
    settings: Settings,
    state: RuntimeState,
    queue: asyncio.Queue[dict[str, Any]],
    stop: asyncio.Event,
) -> None:
    status_path = settings.runtime_dir / "status.json"
    while not stop.is_set():
        atomic_json(status_path, status_document(settings, state, queue.qsize()))
        await stopped_sleep(stop, settings.status_interval_seconds)
    state.health = "stopped" if state.fatal_error is None else "faulted"
    atomic_json(status_path, status_document(settings, state, queue.qsize()))


def acquire_singleton(settings: Settings) -> Any:
    settings.runtime_dir.mkdir(parents=True, exist_ok=True)
    handle = (settings.runtime_dir / "recorder.lock").open("a+", encoding="utf-8")
    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError as error:
        handle.close()
        raise RecorderError("another all-market recorder is already running") from error
    handle.seek(0)
    handle.truncate()
    handle.write(f"{os.getpid()}\n")
    handle.flush()
    return handle


async def run_recorder(settings: Settings, run_seconds: int) -> int:
    logger = configure_logging(settings)
    singleton = acquire_singleton(settings)
    stop = asyncio.Event()
    state = RuntimeState()
    queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=settings.queue_max_records)
    emitter = RecordEmitter(queue)
    writer = JsonlWriter(settings, state, queue)
    rest = ThrottledKalshiRest(settings, state)

    loop = asyncio.get_running_loop()
    for signal_name in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(signal_name, stop.set)
    if run_seconds > 0:
        loop.call_later(run_seconds, stop.set)

    writer_task = asyncio.create_task(writer.run(stop), name="jsonl-writer")
    await emitter.emit(
        kind="recorder_start",
        source="recorder",
        stream="lifecycle",
        payload={
            "pid": os.getpid(),
            "project_root": str(settings.project_root),
            "private_account_recording": False,
            "connection_plan": {"kalshi": 1, "coinbase": 1, "kraken": 1},
            "kalshi_rest_authenticated": False,
        },
    )
    await refresh_spot_products(settings, state, emitter, logger)
    tasks = [
        writer_task,
        asyncio.create_task(
            discovery_loop(settings, state, rest, emitter, stop, logger), name="discovery"
        ),
        asyncio.create_task(kalshi_loop(settings, state, emitter, stop, logger), name="kalshi"),
        asyncio.create_task(
            coinbase_loop(settings, state, emitter, stop, logger), name="coinbase"
        ),
        asyncio.create_task(kraken_loop(settings, state, emitter, stop, logger), name="kraken"),
        asyncio.create_task(sample_loop(settings, state, emitter, stop), name="samples"),
        asyncio.create_task(status_loop(settings, state, queue, stop), name="status"),
    ]
    stop_task = asyncio.create_task(stop.wait(), name="stop-wait")
    state.health = "running"
    logger.info("read-only all-market recorder started")
    exit_code = 0
    try:
        while not stop.is_set():
            done, _ = await asyncio.wait(tasks + [stop_task], return_when=asyncio.FIRST_COMPLETED)
            if stop_task in done:
                break
            for task in done:
                if task is writer_task or task.exception() is not None:
                    error = task.exception() or RecorderError(f"task {task.get_name()} stopped")
                    state.fatal_error = safe_error(error)
                    logger.error(
                        "fatal recorder task failure in %s: %s",
                        task.get_name(),
                        safe_error(error),
                    )
                    exit_code = 2
                    stop.set()
                    break
    finally:
        stop.set()
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(queue.join(), timeout=10)
        for task in tasks:
            if task is not writer_task:
                task.cancel()
        await asyncio.gather(*[task for task in tasks if task is not writer_task], return_exceptions=True)
        if not writer_task.done():
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(writer_task, timeout=10)
        stop_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await stop_task
        singleton.close()
        state.health = "stopped" if state.fatal_error is None else "faulted"
        atomic_json(
            settings.runtime_dir / "status.json",
            status_document(settings, state, queue.qsize()),
        )
        logger.info("read-only all-market recorder stopped")
    return exit_code


def main() -> int:
    try:
        args = parse_args()
        settings = load_settings(args.config)
        if args.check_config:
            print(
                json.dumps(
                    {
                        "valid": True,
                        "project_root": str(settings.project_root),
                        "private_account_recording": False,
                        "candidate_asset_count": len(settings.candidate_assets),
                        "market_refresh_seconds": settings.market_refresh_seconds,
                        "kalshi_rest_authenticated": False,
                    },
                    sort_keys=True,
                )
            )
            return 0
        if args.run_seconds < 0:
            raise RecorderError("--run-seconds cannot be negative")
        return asyncio.run(run_recorder(settings, args.run_seconds))
    except (RecorderError, KeyError, TypeError, ValueError, tomllib.TOMLDecodeError) as error:
        print(f"recorder refused to run: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())

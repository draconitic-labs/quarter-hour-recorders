"""Dependency-free Kalshi / venue stream protocol helpers (Python 3.11+).

Pure helpers for a read-only multi-series recorder:

* select Crypto series with ``frequency == "fifteen_min"``
* map market tickers to series (explicit field, else longest prefix)
* extract CF Benchmark IDs (``BRTI`` / ``*USD_RTI``)
* map reference IDs to Coinbase / Kraken product symbols
* build public Kalshi subscribe / ``update_subscription`` messages only
* reconcile Kalshi orderbook snapshot/delta envelopes with Decimal math

This module never constructs private-account or order-mutating messages.
"""

from __future__ import annotations

import re
from decimal import Decimal, InvalidOperation
from typing import Any, Iterable, Mapping, Sequence

__all__ = [
    "CRYPTO_CATEGORY",
    "FIFTEEN_MIN_FREQUENCY",
    "ONE",
    "PRIVATE_OR_MUTATING_CHANNELS",
    "PUBLIC_SAFE_CHANNELS",
    "KalshiOrderBookReconciler",
    "asset_symbol_from_reference_id",
    "build_cfbenchmarks_subscribe",
    "build_cfbenchmarks_update_indices",
    "build_lifecycle_subscribe",
    "build_orderbook_subscribe",
    "build_ticker_subscribe",
    "build_trade_subscribe",
    "build_update_subscription",
    "coinbase_product_id",
    "extract_cf_benchmark_ids",
    "kraken_symbol",
    "map_market_to_series",
    "select_fifteen_min_crypto_series",
]

ONE = Decimal("1")
CRYPTO_CATEGORY = "Crypto"
FIFTEEN_MIN_FREQUENCY = "fifteen_min"

# Private / account channels — never constructed by builders in this module.
PRIVATE_OR_MUTATING_CHANNELS: frozenset[str] = frozenset(
    {
        "fill",
        "market_positions",
        "user_orders",
        "order_group_updates",
        "communications",
    }
)

# Explicit allow-list used by public / book message builders.
PUBLIC_SAFE_CHANNELS: frozenset[str] = frozenset(
    {
        "ticker",
        "trade",
        "market_lifecycle_v2",
        "multivariate_market_lifecycle",
        "multivariate",
        "cfbenchmarks_value",
        "orderbook_delta",
    }
)

_CF_ID_RE = re.compile(r"^(?:BRTI|[A-Z0-9]+USD_RTI)$")
_TOKEN_SPLIT_RE = re.compile(r"[^A-Za-z0-9_]+")

_UPDATE_ACTIONS = frozenset(
    {
        "add_markets",
        "delete_markets",
        "get_snapshot",
        "subscribe_indices",
        "unsubscribe_indices",
        "indexlist",
    }
)

# Order-mutating / private command verbs that must never appear.
_FORBIDDEN_CMDS = frozenset(
    {
        "create_order",
        "cancel_order",
        "amend_order",
        "decrease_order",
        "batch_create",
        "batch_cancel",
    }
)


# ---------------------------------------------------------------------------
# Series selection and ticker mapping
# ---------------------------------------------------------------------------


def select_fifteen_min_crypto_series(
    series_list: Iterable[Mapping[str, Any]],
) -> list[dict[str, Any]]:
    """Return series whose category is Crypto and frequency is fifteen_min.

    Accepts either a bare list of series objects or the ``{"series": [...]}``
    envelope returned by Kalshi ``GET /series``. Matching is strict:
    ``category == "Crypto"`` and ``frequency == "fifteen_min"``.
    """
    items = _coerce_series_iterable(series_list)
    selected: list[dict[str, Any]] = []
    for raw in items:
        if not isinstance(raw, Mapping):
            continue
        category = raw.get("category")
        frequency = raw.get("frequency")
        if category == CRYPTO_CATEGORY and frequency == FIFTEEN_MIN_FREQUENCY:
            selected.append(dict(raw))
    return selected


def map_market_to_series(
    market_ticker: str,
    known_series: Iterable[str],
    *,
    series_ticker: str | None = None,
    market: Mapping[str, Any] | None = None,
) -> str | None:
    """Map a market ticker to a known series ticker.

    Preference order:

    1. Explicit ``series_ticker`` argument if it is in ``known_series``.
    2. ``series_ticker`` field on ``market`` if present and known.
    3. Longest-prefix match of ``market_ticker`` against known series
       (series must be a full prefix, followed by end-of-string or ``-``).

    Returns ``None`` when no safe mapping exists. Prefix collisions are
    resolved by longest match only; ambiguous equal-length matches return
    ``None``.
    """
    if not isinstance(market_ticker, str) or not market_ticker:
        return None

    known = _normalize_series_set(known_series)
    if not known:
        return None

    # Prefer an explicit series_ticker when it is among the known set.
    if isinstance(series_ticker, str) and series_ticker in known:
        return series_ticker
    if market is not None:
        field = market.get("series_ticker")
        if isinstance(field, str) and field in known:
            return field

    matches: list[str] = []
    for series in known:
        if market_ticker == series or market_ticker.startswith(series + "-"):
            matches.append(series)

    if not matches:
        return None

    max_len = max(len(s) for s in matches)
    longest = [s for s in matches if len(s) == max_len]
    if len(longest) != 1:
        return None
    return longest[0]


# ---------------------------------------------------------------------------
# CF Benchmarks extraction and venue product IDs
# ---------------------------------------------------------------------------


def extract_cf_benchmark_ids(payload: Any) -> list[str]:
    """Recursively collect CF Benchmark IDs from metadata / rules.

    Matches identifiers ``BRTI`` or uppercase ``*USD_RTI`` (letters/digits
    before the ``USD_RTI`` suffix). Values are de-duplicated while preserving
    first-seen order. Tokens are matched after uppercasing so prose like
    ``brti`` still yields ``BRTI``.
    """
    found: list[str] = []
    seen: set[str] = set()

    def _add(token: str) -> None:
        if not token:
            return
        candidate = token.upper()
        if not _CF_ID_RE.match(candidate):
            return
        if candidate not in seen:
            seen.add(candidate)
            found.append(candidate)

    def _walk(node: Any) -> None:
        if isinstance(node, str):
            stripped = node.strip()
            if not stripped:
                return
            # Whole string may be an id; otherwise split on non-alnum/underscore.
            _add(stripped)
            for part in _TOKEN_SPLIT_RE.split(stripped):
                if part and part != stripped:
                    _add(part)
            return
        if isinstance(node, Mapping):
            for key, value in node.items():
                if isinstance(key, str):
                    _walk(key)
                _walk(value)
            return
        if isinstance(node, (list, tuple, set)):
            for item in node:
                _walk(item)
            return

    _walk(payload)
    return found


def asset_symbol_from_reference_id(reference_id: str) -> str | None:
    """Convert a CF reference id to a conventional asset symbol.

    * ``BRTI`` → ``BTC``
    * ``ETHUSD_RTI`` → ``ETH``
    * ``SOLUSD_RTI`` → ``SOL``
    * general ``{ASSET}USD_RTI`` → ``{ASSET}``
    """
    if not isinstance(reference_id, str) or not reference_id:
        return None
    rid = reference_id.strip().upper()
    if not _CF_ID_RE.match(rid):
        return None
    if rid == "BRTI":
        return "BTC"
    if rid.endswith("USD_RTI"):
        asset = rid[: -len("USD_RTI")]
        return asset or None
    return None


def coinbase_product_id(asset_or_reference: str) -> str | None:
    """Return conventional Coinbase product id ``ASSET-USD``."""
    asset = _as_asset_symbol(asset_or_reference)
    if asset is None:
        return None
    return f"{asset}-USD"


def kraken_symbol(asset_or_reference: str) -> str | None:
    """Return conventional Kraken v2 symbol ``ASSET/USD``."""
    asset = _as_asset_symbol(asset_or_reference)
    if asset is None:
        return None
    return f"{asset}/USD"


# ---------------------------------------------------------------------------
# Kalshi message builders (public / read-only only)
# ---------------------------------------------------------------------------


def build_orderbook_subscribe(
    market_tickers: Sequence[str],
    *,
    msg_id: int = 1,
    use_yes_price: bool = True,
) -> dict[str, Any]:
    """Subscribe to ``orderbook_delta`` for one or more markets."""
    tickers = _require_ticker_list(market_tickers)
    msg = {
        "id": int(msg_id),
        "cmd": "subscribe",
        "params": {
            "channels": ["orderbook_delta"],
            "market_tickers": tickers,
            "use_yes_price": bool(use_yes_price),
        },
    }
    _assert_public_message(msg)
    return msg


def build_ticker_subscribe(
    market_tickers: Sequence[str] | None = None,
    *,
    msg_id: int = 1,
) -> dict[str, Any]:
    """Subscribe to public ``ticker`` (optionally scoped to market tickers)."""
    params: dict[str, Any] = {"channels": ["ticker"]}
    if market_tickers is not None:
        params["market_tickers"] = _require_ticker_list(market_tickers)
    msg = {"id": int(msg_id), "cmd": "subscribe", "params": params}
    _assert_public_message(msg)
    return msg


def build_trade_subscribe(
    market_tickers: Sequence[str],
    *,
    msg_id: int = 1,
) -> dict[str, Any]:
    """Subscribe to public ``trade`` for one or more markets."""
    tickers = _require_ticker_list(market_tickers)
    msg = {
        "id": int(msg_id),
        "cmd": "subscribe",
        "params": {
            "channels": ["trade"],
            "market_tickers": tickers,
        },
    }
    _assert_public_message(msg)
    return msg


def build_lifecycle_subscribe(*, msg_id: int = 1) -> dict[str, Any]:
    """Subscribe to public ``market_lifecycle_v2`` (all markets)."""
    msg = {
        "id": int(msg_id),
        "cmd": "subscribe",
        "params": {"channels": ["market_lifecycle_v2"]},
    }
    _assert_public_message(msg)
    return msg


def build_cfbenchmarks_subscribe(
    index_ids: Sequence[str] | None = None,
    *,
    msg_id: int = 1,
) -> dict[str, Any]:
    """Subscribe to ``cfbenchmarks_value``, optionally seeding ``index_ids``."""
    params: dict[str, Any] = {"channels": ["cfbenchmarks_value"]}
    if index_ids is not None:
        params["index_ids"] = _require_index_list(index_ids)
    msg = {"id": int(msg_id), "cmd": "subscribe", "params": params}
    _assert_public_message(msg)
    return msg


def build_update_subscription(
    *,
    sid: int,
    action: str,
    market_tickers: Sequence[str] | None = None,
    index_ids: Sequence[str] | None = None,
    msg_id: int = 1,
) -> dict[str, Any]:
    """Build a public ``update_subscription`` command.

    Allowed actions: ``add_markets``, ``delete_markets``, ``get_snapshot``,
    ``subscribe_indices``, ``unsubscribe_indices``, ``indexlist``.
    """
    if action not in _UPDATE_ACTIONS:
        raise ValueError(f"unsupported or forbidden update_subscription action: {action!r}")
    if not isinstance(sid, int) or isinstance(sid, bool) or sid < 1:
        raise ValueError("sid must be a positive int")

    params: dict[str, Any] = {"sid": int(sid), "action": action}

    if action in {"add_markets", "delete_markets", "get_snapshot"}:
        if market_tickers is None:
            raise ValueError(f"{action} requires market_tickers")
        params["market_tickers"] = _require_ticker_list(market_tickers)
    elif action in {"subscribe_indices", "unsubscribe_indices"}:
        if index_ids is None:
            raise ValueError(f"{action} requires index_ids")
        params["index_ids"] = _require_index_list(index_ids)
    # indexlist: no extra fields

    msg = {"id": int(msg_id), "cmd": "update_subscription", "params": params}
    _assert_public_message(msg)
    return msg


def build_cfbenchmarks_update_indices(
    *,
    sid: int,
    action: str,
    index_ids: Sequence[str] | None = None,
    msg_id: int = 1,
) -> dict[str, Any]:
    """Convenience wrapper for CF index list updates / discovery."""
    if action not in {"subscribe_indices", "unsubscribe_indices", "indexlist"}:
        raise ValueError(f"invalid CF benchmarks action: {action!r}")
    return build_update_subscription(
        sid=sid,
        action=action,
        index_ids=index_ids,
        msg_id=msg_id,
    )


# ---------------------------------------------------------------------------
# Order book reconciler
# ---------------------------------------------------------------------------


class KalshiOrderBookReconciler:
    """Exact Decimal order-book reconciler for Kalshi snapshot/delta envelopes.

    Parameters
    ----------
    use_yes_price:
        When ``True`` (default), NO-side prices in envelopes are treated as
        already on the yes-leg scale (matching a subscribe with
        ``use_yes_price: true``). They are stored once as YES-ask levels.
        When ``False``, NO-side prices are treated as no-leg bids and are
        converted once via ``1 - p`` into YES-ask levels on ingest.

    Sequence integrity
    ------------------
    * Snapshot resets the book and sets ``last_seq``.
    * Delta with ``seq == last_seq`` is ignored (duplicate).
    * Delta with ``seq != last_seq + 1`` marks the book invalid (gap).
    * Zero (or non-positive) quantity levels are removed.
    """

    __slots__ = (
        "use_yes_price",
        "yes_bids",
        "yes_asks",
        "last_seq",
        "valid",
        "market_ticker",
        "market_id",
        "invalid_reason",
    )

    def __init__(self, *, use_yes_price: bool = True) -> None:
        self.use_yes_price = bool(use_yes_price)
        self.yes_bids: dict[Decimal, Decimal] = {}
        self.yes_asks: dict[Decimal, Decimal] = {}
        self.last_seq: int | None = None
        self.valid: bool = False
        self.market_ticker: str | None = None
        self.market_id: str | None = None
        self.invalid_reason: str | None = None

    # -- public API --------------------------------------------------------

    def reset(self) -> None:
        self.yes_bids.clear()
        self.yes_asks.clear()
        self.last_seq = None
        self.valid = False
        self.market_ticker = None
        self.market_id = None
        self.invalid_reason = None

    def apply(self, envelope: Mapping[str, Any]) -> bool:
        """Apply a snapshot or delta envelope. Returns True if book is valid."""
        if not isinstance(envelope, Mapping):
            self._mark_invalid("envelope is not a mapping")
            return False

        msg_type = envelope.get("type")
        seq = envelope.get("seq")
        msg = envelope.get("msg")

        if msg_type not in {"orderbook_snapshot", "orderbook_delta"}:
            self._mark_invalid(f"unsupported type: {msg_type!r}")
            return False
        if not isinstance(seq, int) or isinstance(seq, bool) or seq < 1:
            self._mark_invalid("missing or invalid seq")
            return False
        if not isinstance(msg, Mapping):
            self._mark_invalid("missing or invalid msg")
            return False

        if msg_type == "orderbook_snapshot":
            return self._apply_snapshot(seq, msg)
        return self._apply_delta(seq, msg)

    @property
    def best_yes_bid(self) -> Decimal | None:
        if not self.valid or not self.yes_bids:
            return None
        return max(self.yes_bids)

    @property
    def best_yes_ask(self) -> Decimal | None:
        if not self.valid or not self.yes_asks:
            return None
        return min(self.yes_asks)

    @property
    def best_yes_bid_qty(self) -> Decimal | None:
        price = self.best_yes_bid
        if price is None:
            return None
        return self.yes_bids.get(price)

    @property
    def best_yes_ask_qty(self) -> Decimal | None:
        price = self.best_yes_ask
        if price is None:
            return None
        return self.yes_asks.get(price)

    def top_of_book(self) -> dict[str, Decimal | None]:
        """Normalized best YES bid/ask and quantities."""
        return {
            "yes_bid": self.best_yes_bid,
            "yes_bid_qty": self.best_yes_bid_qty,
            "yes_ask": self.best_yes_ask,
            "yes_ask_qty": self.best_yes_ask_qty,
        }

    # -- internals ---------------------------------------------------------

    def _apply_snapshot(self, seq: int, msg: Mapping[str, Any]) -> bool:
        ticker = msg.get("market_ticker")
        if not isinstance(ticker, str) or not ticker:
            self._mark_invalid("snapshot missing market_ticker")
            return False

        yes_levels = self._parse_level_array(msg.get("yes_dollars_fp"), side="yes")
        no_levels = self._parse_level_array(msg.get("no_dollars_fp"), side="no")
        if yes_levels is None or no_levels is None:
            return False

        self.yes_bids = yes_levels
        self.yes_asks = no_levels  # already converted to YES-ask prices
        self.last_seq = seq
        self.market_ticker = ticker
        mid = msg.get("market_id")
        self.market_id = mid if isinstance(mid, str) else None
        self.valid = True
        self.invalid_reason = None
        return True

    def _apply_delta(self, seq: int, msg: Mapping[str, Any]) -> bool:
        if not self.valid or self.last_seq is None:
            self._mark_invalid("delta before snapshot")
            return False

        if seq == self.last_seq:
            # Duplicate — ignore, keep valid.
            return True
        if seq != self.last_seq + 1:
            self._mark_invalid(f"sequence gap: expected {self.last_seq + 1}, got {seq}")
            return False

        ticker = msg.get("market_ticker")
        if isinstance(ticker, str) and self.market_ticker and ticker != self.market_ticker:
            self._mark_invalid("market_ticker mismatch on delta")
            return False

        side = msg.get("side")
        if side not in {"yes", "no"}:
            self._mark_invalid(f"invalid side: {side!r}")
            return False

        try:
            price = Decimal(str(msg.get("price_dollars")))
            delta = Decimal(str(msg.get("delta_fp")))
        except (InvalidOperation, TypeError, ValueError):
            self._mark_invalid("invalid price_dollars or delta_fp")
            return False

        if side == "yes":
            book = self.yes_bids
            key = price
        else:
            book = self.yes_asks
            key = self._normalize_no_price(price)

        new_qty = book.get(key, Decimal("0")) + delta
        if new_qty <= 0:
            book.pop(key, None)
        else:
            book[key] = new_qty

        self.last_seq = seq
        return True

    def _normalize_no_price(self, price: Decimal) -> Decimal:
        """Map a NO-side price into YES-ask space exactly once."""
        if self.use_yes_price:
            # Server already reported yes-leg prices for the NO side.
            return price
        return ONE - price

    def _parse_level_array(
        self,
        raw: Any,
        *,
        side: str,
    ) -> dict[Decimal, Decimal] | None:
        if raw is None:
            return {}
        if not isinstance(raw, list):
            self._mark_invalid(f"{side} levels must be a list")
            return None

        out: dict[Decimal, Decimal] = {}
        for entry in raw:
            if not isinstance(entry, (list, tuple)) or len(entry) != 2:
                self._mark_invalid(f"malformed {side} level: {entry!r}")
                return None
            try:
                price = Decimal(str(entry[0]))
                qty = Decimal(str(entry[1]))
            except (InvalidOperation, TypeError, ValueError):
                self._mark_invalid(f"non-decimal {side} level: {entry!r}")
                return None
            if qty <= 0:
                continue
            if side == "no":
                price = self._normalize_no_price(price)
            # Later duplicate prices: last write wins (snapshot is authoritative).
            out[price] = qty
        return out

    def _mark_invalid(self, reason: str) -> None:
        self.valid = False
        self.invalid_reason = reason


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------


def _coerce_series_iterable(
    series_list: Iterable[Mapping[str, Any]] | Mapping[str, Any],
) -> list[Any]:
    if isinstance(series_list, Mapping):
        inner = series_list.get("series")
        if isinstance(inner, list):
            return list(inner)
        # Single series object?
        if "ticker" in series_list and "frequency" in series_list:
            return [series_list]
        return []
    try:
        return list(series_list)
    except TypeError:
        return []


def _normalize_series_set(known_series: Iterable[str]) -> set[str]:
    out: set[str] = set()
    for item in known_series:
        if isinstance(item, str) and item:
            out.add(item)
        elif isinstance(item, Mapping):
            ticker = item.get("ticker")
            if isinstance(ticker, str) and ticker:
                out.add(ticker)
    return out


def _as_asset_symbol(asset_or_reference: str) -> str | None:
    if not isinstance(asset_or_reference, str) or not asset_or_reference:
        return None
    raw = asset_or_reference.strip().upper()
    if _CF_ID_RE.match(raw):
        return asset_symbol_from_reference_id(raw)
    # Already an asset symbol (letters/digits only).
    if re.fullmatch(r"[A-Z][A-Z0-9]{0,15}", raw):
        return raw
    return None


def _require_ticker_list(market_tickers: Sequence[str]) -> list[str]:
    if not isinstance(market_tickers, Sequence) or isinstance(market_tickers, (str, bytes)):
        raise TypeError("market_tickers must be a sequence of strings")
    out: list[str] = []
    for t in market_tickers:
        if not isinstance(t, str) or not t:
            raise ValueError(f"invalid market ticker: {t!r}")
        out.append(t)
    if not out:
        raise ValueError("market_tickers must be non-empty")
    return out


def _require_index_list(index_ids: Sequence[str]) -> list[str]:
    if not isinstance(index_ids, Sequence) or isinstance(index_ids, (str, bytes)):
        raise TypeError("index_ids must be a sequence of strings")
    out: list[str] = []
    for i in index_ids:
        if not isinstance(i, str) or not i:
            raise ValueError(f"invalid index id: {i!r}")
        out.append(i)
    if not out:
        raise ValueError("index_ids must be non-empty")
    return out


def _assert_public_message(msg: Mapping[str, Any]) -> None:
    cmd = msg.get("cmd")
    if cmd in _FORBIDDEN_CMDS:
        raise ValueError(f"forbidden command: {cmd!r}")
    if cmd not in {"subscribe", "update_subscription", "unsubscribe", "list_subscriptions"}:
        raise ValueError(f"unsupported command for public builders: {cmd!r}")
    params = msg.get("params")
    if not isinstance(params, Mapping):
        return
    channels = params.get("channels")
    if channels is None:
        return
    if not isinstance(channels, list):
        raise ValueError("channels must be a list")
    for ch in channels:
        if ch in PRIVATE_OR_MUTATING_CHANNELS:
            raise ValueError(f"private channel not allowed: {ch!r}")
        if ch not in PUBLIC_SAFE_CHANNELS:
            raise ValueError(f"channel not allowed in public builders: {ch!r}")

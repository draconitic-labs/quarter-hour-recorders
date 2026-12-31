#!/usr/bin/env python3
"""Standard-library tests for stream_protocol helpers."""

from __future__ import annotations

import sys
import unittest
from decimal import Decimal
from pathlib import Path

# Import the dependency-free module from the sibling code/ directory.
_CODE_DIR = Path(__file__).resolve().parents[1] / "code"
if str(_CODE_DIR) not in sys.path:
    sys.path.insert(0, str(_CODE_DIR))

import stream_protocol as sp  # noqa: E402


class TestSelectFifteenMinCryptoSeries(unittest.TestCase):
    def test_strict_filter(self) -> None:
        series = [
            {"ticker": "KXBTC15M", "category": "Crypto", "frequency": "fifteen_min"},
            {"ticker": "KXBTCD", "category": "Crypto", "frequency": "daily"},
            {"ticker": "KXHIGHNY", "category": "Climate", "frequency": "fifteen_min"},
            {"ticker": "KXETH15M", "category": "Crypto", "frequency": "fifteen_min"},
            {"ticker": "BAD", "category": "crypto", "frequency": "fifteen_min"},  # case
            {"ticker": "BAD2", "category": "Crypto", "frequency": "15min"},
        ]
        out = sp.select_fifteen_min_crypto_series(series)
        tickers = [s["ticker"] for s in out]
        self.assertEqual(tickers, ["KXBTC15M", "KXETH15M"])

    def test_envelope_and_malformed(self) -> None:
        envelope = {
            "series": [
                {"ticker": "A", "category": "Crypto", "frequency": "fifteen_min"},
                "not-a-dict",
                {"ticker": "B", "category": "Crypto"},  # missing frequency
            ]
        }
        out = sp.select_fifteen_min_crypto_series(envelope)
        self.assertEqual([s["ticker"] for s in out], ["A"])

    def test_empty(self) -> None:
        self.assertEqual(sp.select_fifteen_min_crypto_series([]), [])
        self.assertEqual(sp.select_fifteen_min_crypto_series({}), [])


class TestMapMarketToSeries(unittest.TestCase):
    def test_explicit_field_preferred(self) -> None:
        known = ["KXBTC", "KXBTC15M"]
        # Explicit series_ticker wins even if a shorter prefix also matches.
        self.assertEqual(
            sp.map_market_to_series(
                "KXBTC15M-26AUG111500-00",
                known,
                series_ticker="KXBTC15M",
            ),
            "KXBTC15M",
        )
        self.assertEqual(
            sp.map_market_to_series(
                "KXBTC15M-26AUG111500-00",
                known,
                market={"series_ticker": "KXBTC15M"},
            ),
            "KXBTC15M",
        )

    def test_longest_prefix(self) -> None:
        known = ["KXBTC", "KXBTC15M", "KXETH15M"]
        self.assertEqual(
            sp.map_market_to_series("KXBTC15M-26AUG111500-00", known),
            "KXBTC15M",
        )
        self.assertEqual(
            sp.map_market_to_series("KXBTC-26AUG111500-00", known),
            "KXBTC",
        )

    def test_prefix_collision_equal_length(self) -> None:
        # Two distinct series of equal length both matching is impossible with
        # startswith+hyphen unless identical; craft via overlapping known set
        # that both match the same ticker only if identical. Equal-length
        # ambiguity: market equals neither full series and both prefixes match
        # only if series strings differ — use synthetic series without hyphen rule
        # by having market ticker start with both AA and AB? can't. Instead
        # ensure non-prefix series does not match.
        known = ["FOO", "BAR"]
        self.assertIsNone(sp.map_market_to_series("BAZ-1", known))

    def test_prefix_requires_boundary(self) -> None:
        # KXBTC must not steal KXBTC15M when only KXBTC known... wait if only
        # KXBTC known, KXBTC15M-... starts with KXBTC-? "KXBTC15M-".startswith("KXBTC-") is False.
        known = ["KXBTC"]
        self.assertIsNone(sp.map_market_to_series("KXBTC15M-26AUG-00", known))
        self.assertEqual(sp.map_market_to_series("KXBTC-26AUG-00", known), "KXBTC")

    def test_malformed_input(self) -> None:
        self.assertIsNone(sp.map_market_to_series("", ["KXBTC15M"]))
        self.assertIsNone(sp.map_market_to_series("KXBTC15M-1", []))
        self.assertIsNone(sp.map_market_to_series("KXBTC15M-1", [""]))  # type: ignore[list-item]


class TestExtractCfBenchmarkIds(unittest.TestCase):
    def test_recursive_extraction(self) -> None:
        payload = {
            "rules_primary": "Settles to CF Benchmarks BRTI at close.",
            "nested": {
                "sources": ["ETHUSD_RTI", "not_an_id", "solusd_rti"],
                "noise": 123,
            },
            "list": [{"x": "DOGEUSD_RTI"}, "BRTI"],
        }
        ids = sp.extract_cf_benchmark_ids(payload)
        self.assertEqual(ids, ["BRTI", "ETHUSD_RTI", "SOLUSD_RTI", "DOGEUSD_RTI"])

    def test_rejects_partial_tokens(self) -> None:
        self.assertEqual(sp.extract_cf_benchmark_ids("MYBRTI"), [])
        self.assertEqual(sp.extract_cf_benchmark_ids("USD_RTI"), [])
        self.assertEqual(sp.extract_cf_benchmark_ids({"a": None, "b": []}), [])


class TestReferenceToVenueProducts(unittest.TestCase):
    def test_asset_and_products(self) -> None:
        self.assertEqual(sp.asset_symbol_from_reference_id("BRTI"), "BTC")
        self.assertEqual(sp.asset_symbol_from_reference_id("ETHUSD_RTI"), "ETH")
        self.assertEqual(sp.asset_symbol_from_reference_id("SOLUSD_RTI"), "SOL")
        self.assertEqual(sp.coinbase_product_id("BRTI"), "BTC-USD")
        self.assertEqual(sp.kraken_symbol("ETHUSD_RTI"), "ETH/USD")
        self.assertEqual(sp.coinbase_product_id("SOL"), "SOL-USD")
        self.assertEqual(sp.kraken_symbol("DOGE"), "DOGE/USD")

    def test_malformed(self) -> None:
        self.assertIsNone(sp.asset_symbol_from_reference_id(""))
        self.assertIsNone(sp.asset_symbol_from_reference_id("NOT_AN_ID"))
        self.assertIsNone(sp.coinbase_product_id(""))
        self.assertIsNone(sp.kraken_symbol(""))


class TestMessageBuilders(unittest.TestCase):
    def test_orderbook_subscribe_use_yes_price(self) -> None:
        msg = sp.build_orderbook_subscribe(
            ["KXBTC15M-1", "KXETH15M-1"],
            msg_id=7,
            use_yes_price=True,
        )
        self.assertEqual(msg["cmd"], "subscribe")
        self.assertEqual(msg["id"], 7)
        self.assertEqual(msg["params"]["channels"], ["orderbook_delta"])
        self.assertEqual(
            msg["params"]["market_tickers"],
            ["KXBTC15M-1", "KXETH15M-1"],
        )
        self.assertIs(msg["params"]["use_yes_price"], True)

    def test_public_channels(self) -> None:
        self.assertEqual(
            sp.build_ticker_subscribe(["T1"])["params"]["channels"],
            ["ticker"],
        )
        self.assertEqual(
            sp.build_trade_subscribe(["T1"])["params"]["channels"],
            ["trade"],
        )
        self.assertEqual(
            sp.build_lifecycle_subscribe()["params"]["channels"],
            ["market_lifecycle_v2"],
        )
        cf = sp.build_cfbenchmarks_subscribe(["BRTI", "ETHUSD_RTI"], msg_id=3)
        self.assertEqual(cf["params"]["channels"], ["cfbenchmarks_value"])
        self.assertEqual(cf["params"]["index_ids"], ["BRTI", "ETHUSD_RTI"])

    def test_update_subscription(self) -> None:
        add = sp.build_update_subscription(
            sid=9,
            action="add_markets",
            market_tickers=["NEW-1"],
            msg_id=10,
        )
        self.assertEqual(add["cmd"], "update_subscription")
        self.assertEqual(add["params"]["action"], "add_markets")
        self.assertEqual(add["params"]["sid"], 9)
        self.assertEqual(add["params"]["market_tickers"], ["NEW-1"])

        delete = sp.build_update_subscription(
            sid=9,
            action="delete_markets",
            market_tickers=["OLD-1"],
        )
        self.assertEqual(delete["params"]["action"], "delete_markets")

        snap = sp.build_update_subscription(
            sid=9,
            action="get_snapshot",
            market_tickers=["M1"],
        )
        self.assertEqual(snap["params"]["action"], "get_snapshot")

        idx = sp.build_cfbenchmarks_update_indices(
            sid=2,
            action="subscribe_indices",
            index_ids=["SOLUSD_RTI"],
        )
        self.assertEqual(idx["params"]["action"], "subscribe_indices")
        self.assertEqual(idx["params"]["index_ids"], ["SOLUSD_RTI"])

    def test_builders_reject_malformed(self) -> None:
        with self.assertRaises(ValueError):
            sp.build_orderbook_subscribe([])
        with self.assertRaises(ValueError):
            sp.build_trade_subscribe([""])
        with self.assertRaises(ValueError):
            sp.build_update_subscription(sid=1, action="add_markets")
        with self.assertRaises(ValueError):
            sp.build_update_subscription(
                sid=1,
                action="place_order",  # type: ignore[arg-type]
                market_tickers=["X"],
            )
        with self.assertRaises(ValueError):
            sp.build_update_subscription(sid=0, action="indexlist")

    def test_no_private_channels_in_builders(self) -> None:
        msgs = [
            sp.build_orderbook_subscribe(["M"]),
            sp.build_ticker_subscribe(),
            sp.build_trade_subscribe(["M"]),
            sp.build_lifecycle_subscribe(),
            sp.build_cfbenchmarks_subscribe(["BRTI"]),
            sp.build_update_subscription(
                sid=1, action="add_markets", market_tickers=["M"]
            ),
        ]
        for msg in msgs:
            channels = msg.get("params", {}).get("channels", [])
            for ch in channels:
                self.assertNotIn(ch, sp.PRIVATE_OR_MUTATING_CHANNELS)
            self.assertNotIn(msg["cmd"], {"create_order", "cancel_order", "amend_order"})


class TestOrderBookReconciler(unittest.TestCase):
    def _snapshot(
        self,
        seq: int = 1,
        *,
        yes: list | None = None,
        no: list | None = None,
        ticker: str = "MKT-1",
    ) -> dict:
        msg: dict = {
            "market_ticker": ticker,
            "market_id": "00000000-0000-0000-0000-000000000001",
        }
        if yes is not None:
            msg["yes_dollars_fp"] = yes
        if no is not None:
            msg["no_dollars_fp"] = no
        return {
            "type": "orderbook_snapshot",
            "sid": 1,
            "seq": seq,
            "msg": msg,
        }

    def _delta(
        self,
        seq: int,
        *,
        side: str,
        price: str,
        delta: str,
        ticker: str = "MKT-1",
    ) -> dict:
        return {
            "type": "orderbook_delta",
            "sid": 1,
            "seq": seq,
            "msg": {
                "market_ticker": ticker,
                "market_id": "00000000-0000-0000-0000-000000000001",
                "side": side,
                "price_dollars": price,
                "delta_fp": delta,
            },
        }

    def test_snapshot_top_of_book_use_yes_price(self) -> None:
        # With use_yes_price, NO levels arrive already on the yes-leg scale.
        book = sp.KalshiOrderBookReconciler(use_yes_price=True)
        ok = book.apply(
            self._snapshot(
                1,
                yes=[["0.40", "10"], ["0.42", "3"]],
                no=[["0.55", "7"], ["0.50", "2"]],  # yes-leg asks
            )
        )
        self.assertTrue(ok)
        self.assertTrue(book.valid)
        self.assertEqual(book.best_yes_bid, Decimal("0.42"))
        self.assertEqual(book.best_yes_bid_qty, Decimal("3"))
        self.assertEqual(book.best_yes_ask, Decimal("0.50"))
        self.assertEqual(book.best_yes_ask_qty, Decimal("2"))
        top = book.top_of_book()
        self.assertEqual(top["yes_bid"], Decimal("0.42"))
        self.assertEqual(top["yes_ask"], Decimal("0.50"))

    def test_no_price_conversion_legacy(self) -> None:
        # Without use_yes_price, NO is no-leg: convert once to yes-ask via 1-p.
        book = sp.KalshiOrderBookReconciler(use_yes_price=False)
        self.assertTrue(
            book.apply(
                self._snapshot(
                    1,
                    yes=[["0.40", "5"]],
                    no=[["0.30", "9"]],  # no-leg bid 0.30 → yes ask 0.70
                )
            )
        )
        self.assertEqual(book.best_yes_bid, Decimal("0.40"))
        self.assertEqual(book.best_yes_ask, Decimal("0.70"))
        self.assertEqual(book.best_yes_ask_qty, Decimal("9"))

        # Delta on NO side also converts once.
        self.assertTrue(
            book.apply(self._delta(2, side="no", price="0.25", delta="4.00"))
        )
        # new yes-ask at 0.75
        self.assertEqual(book.yes_asks[Decimal("0.75")], Decimal("4.00"))
        self.assertEqual(book.best_yes_ask, Decimal("0.70"))

    def test_no_price_conversion_when_use_yes_price_active(self) -> None:
        # Active use_yes_price: NO prices stay on yes-leg (converted once by
        # the server / not double-converted by the reconciler).
        book = sp.KalshiOrderBookReconciler(use_yes_price=True)
        self.assertTrue(
            book.apply(
                self._snapshot(
                    1,
                    yes=[["0.40", "1"]],
                    no=[["0.70", "2"]],  # already yes-leg (was 0.30 no-leg)
                )
            )
        )
        self.assertEqual(book.best_yes_ask, Decimal("0.70"))
        self.assertTrue(
            book.apply(self._delta(2, side="no", price="0.65", delta="3"))
        )
        self.assertEqual(book.yes_asks[Decimal("0.65")], Decimal("3"))
        self.assertEqual(book.best_yes_ask, Decimal("0.65"))

    def test_duplicate_and_gap(self) -> None:
        book = sp.KalshiOrderBookReconciler(use_yes_price=True)
        self.assertTrue(
            book.apply(self._snapshot(5, yes=[["0.50", "10"]], no=[["0.60", "8"]]))
        )
        # Duplicate seq ignored.
        self.assertTrue(
            book.apply(self._delta(5, side="yes", price="0.50", delta="1"))
        )
        self.assertEqual(book.yes_bids[Decimal("0.50")], Decimal("10"))
        self.assertTrue(book.valid)

        # Next valid.
        self.assertTrue(
            book.apply(self._delta(6, side="yes", price="0.50", delta="2"))
        )
        self.assertEqual(book.yes_bids[Decimal("0.50")], Decimal("12"))

        # Gap invalidates.
        self.assertFalse(
            book.apply(self._delta(9, side="yes", price="0.50", delta="1"))
        )
        self.assertFalse(book.valid)
        self.assertIn("gap", book.invalid_reason or "")

    def test_zero_level_removed(self) -> None:
        book = sp.KalshiOrderBookReconciler(use_yes_price=True)
        self.assertTrue(
            book.apply(self._snapshot(1, yes=[["0.44", "10"]], no=[["0.56", "5"]]))
        )
        self.assertTrue(
            book.apply(self._delta(2, side="yes", price="0.44", delta="-10"))
        )
        self.assertNotIn(Decimal("0.44"), book.yes_bids)
        self.assertIsNone(book.best_yes_bid)

        # Zero / non-positive levels in snapshot are dropped.
        book2 = sp.KalshiOrderBookReconciler(use_yes_price=True)
        self.assertTrue(
            book2.apply(
                self._snapshot(
                    1,
                    yes=[["0.10", "0"], ["0.20", "4"]],
                    no=[["0.90", "-1"], ["0.80", "2"]],
                )
            )
        )
        self.assertEqual(set(book2.yes_bids), {Decimal("0.20")})
        self.assertEqual(set(book2.yes_asks), {Decimal("0.80")})

    def test_malformed_envelopes(self) -> None:
        book = sp.KalshiOrderBookReconciler()
        self.assertFalse(book.apply({"type": "trade", "seq": 1, "msg": {}}))
        self.assertFalse(book.apply({"type": "orderbook_snapshot", "seq": 1}))
        self.assertFalse(
            book.apply(
                {
                    "type": "orderbook_snapshot",
                    "seq": 1,
                    "msg": {
                        "market_ticker": "M",
                        "yes_dollars_fp": [["bad", "x"]],
                    },
                }
            )
        )
        # Delta before snapshot.
        book2 = sp.KalshiOrderBookReconciler()
        self.assertFalse(
            book2.apply(self._delta(1, side="yes", price="0.5", delta="1"))
        )

    def test_empty_sides(self) -> None:
        book = sp.KalshiOrderBookReconciler(use_yes_price=True)
        self.assertTrue(book.apply(self._snapshot(1, yes=None, no=None)))
        self.assertTrue(book.valid)
        self.assertIsNone(book.best_yes_bid)
        self.assertIsNone(book.best_yes_ask)


if __name__ == "__main__":
    unittest.main()

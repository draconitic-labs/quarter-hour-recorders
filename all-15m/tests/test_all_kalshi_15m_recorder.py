from __future__ import annotations

import asyncio
from dataclasses import replace
import json
from pathlib import Path
import sys
import tempfile
import time
import unittest


PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT / "code"))

from all_kalshi_15m_recorder import (  # noqa: E402
    RuntimeState,
    discovery_loop,
    evaluation_sample,
    extract_reference_ids,
    load_settings,
    sanitize_kalshi_public,
    status_document,
)


def project() -> Path:
    """The real config beside placeholder key files."""
    root = Path(tempfile.mkdtemp()).resolve()
    (root / "config").mkdir()
    (root / "secrets").mkdir()
    (root / "config" / "recorder.toml").write_bytes(
        (PROJECT_ROOT / "config" / "recorder.toml").read_bytes()
    )
    for name in ("key-id.json", "private-key.pem"):
        (root / "secrets" / name).write_text("placeholder", encoding="utf-8")
        (root / "secrets" / name).chmod(0o600)
    return root


PROJECT = project()


class SettingsTests(unittest.TestCase):
    def test_real_config_is_read_only_and_project_scoped(self) -> None:
        settings = load_settings(PROJECT / "config" / "recorder.toml")
        self.assertEqual(settings.project_root, PROJECT)
        self.assertIn("key-id.json", str(settings.key_id_file))
        self.assertIn("private-key.pem", str(settings.private_key_file))
        self.assertNotIn("production-write", str(settings.key_id_file))
        self.assertGreaterEqual(settings.market_refresh_seconds, 60)
        self.assertGreaterEqual(settings.rest_minimum_interval_seconds, 2)


class DiscoveryStateTests(unittest.TestCase):
    def test_recovery_catalog_covers_all_current_series(self) -> None:
        state = RuntimeState()
        self.assertEqual(len(state.series), 14)
        self.assertIn("KXBTC15M", state.series)
        self.assertIn("KXCRYPTOCOMP15M", state.series)
        self.assertIn("KXZEC15M", state.series)

    def test_unrelated_market_is_rejected(self) -> None:
        state = RuntimeState()
        self.assertFalse(state.merge_market({"ticker": "KXNCAAB-UNRELATED"}))
        self.assertEqual(state.markets, {})

    def test_rules_spelling_without_underscore_is_normalized(self) -> None:
        value = {
            "rules_primary": "Compare ETHUSDRTI with SOLUSDRTI and BRTI at close.",
        }
        self.assertEqual(
            extract_reference_ids(value),
            ["BRTI", "ETHUSD_RTI", "SOLUSD_RTI"],
        )

    def test_head_to_head_market_gets_both_assets(self) -> None:
        state = RuntimeState()
        market = {
            "ticker": "KXCRYPTOCOMP15M-TEST",
            "series_ticker": "KXCRYPTOCOMP15M",
            "open_time": 1,
            "close_time": 9_999_999_999,
            "rules_primary": "Compare ETHUSDRTI with SOLUSDRTI.",
            "status": "active",
        }
        self.assertTrue(state.merge_market(market))
        stored = state.markets[market["ticker"]]
        self.assertEqual(state.assets_for_market(stored), ["ETH", "SOL"])
        self.assertEqual(
            state.reference_ids_for_market(stored),
            ["ETHUSD_RTI", "SOLUSD_RTI"],
        )

    def test_closed_market_state_is_pruned_without_touching_live_state(self) -> None:
        state = RuntimeState()
        now_ms = time.time_ns() // 1_000_000
        old_ticker = "KXBTC15M-OLD"
        live_ticker = "KXBTC15M-LIVE"
        state.merge_market(
            {
                "ticker": old_ticker,
                "series_ticker": "KXBTC15M",
                "close_time": now_ms - 7_200_000,
            }
        )
        state.merge_market(
            {
                "ticker": live_ticker,
                "series_ticker": "KXBTC15M",
                "close_time": now_ms + 60_000,
            }
        )
        state.kalshi_tickers[old_ticker] = {"received_unix_ms": now_ms}
        state.kalshi_trades[old_ticker] = {"received_unix_ms": now_ms}
        revision = state.subscription_revision

        self.assertEqual(state.prune_closed_markets(now_ms), 1)
        self.assertNotIn(old_ticker, state.markets)
        self.assertNotIn(old_ticker, state.books)
        self.assertNotIn(old_ticker, state.kalshi_tickers)
        self.assertNotIn(old_ticker, state.kalshi_trades)
        self.assertIn(live_ticker, state.markets)
        self.assertEqual(state.pruned_market_total, 1)
        self.assertEqual(state.subscription_revision, revision + 1)


class DiscoveryLoopTests(unittest.IsolatedAsyncioTestCase):
    async def test_market_discovery_queries_every_series_directly(self) -> None:
        state = RuntimeState()
        series_tickers = sorted(state.series)
        stop = asyncio.Event()

        class FakeRest:
            def __init__(self) -> None:
                self.market_queries: list[dict[str, object]] = []

            async def get(self, path: str, query: dict[str, object]) -> object:
                if path == "/series":
                    return {"series": list(state.series.values())}
                self.market_queries.append(dict(query))
                series = str(query["series_ticker"])
                if len(self.market_queries) == len(series_tickers):
                    stop.set()
                return {
                    "markets": [
                        {
                            "ticker": f"{series}-TEST",
                            "status": "active",
                            "open_time": "2020-01-01T00:00:00Z",
                            "close_time": "2099-01-01T00:00:00Z",
                        }
                    ]
                }

        class FakeEmitter:
            async def emit(self, **_: object) -> None:
                return None

        settings = load_settings(PROJECT / "config" / "recorder.toml")
        rest = FakeRest()
        with tempfile.TemporaryDirectory() as temporary:
            isolated = replace(settings, runtime_dir=Path(temporary))
            await discovery_loop(
                isolated,
                state,
                rest,  # type: ignore[arg-type]
                FakeEmitter(),  # type: ignore[arg-type]
                stop,
                __import__("logging").getLogger("discovery-test"),
            )

        self.assertEqual(len(rest.market_queries), len(series_tickers))
        self.assertEqual(
            {str(query["series_ticker"]) for query in rest.market_queries},
            set(series_tickers),
        )
        self.assertTrue(all("cursor" not in query for query in rest.market_queries))
        self.assertEqual(len(state.active_markets()), len(series_tickers))


class PrivacyAndSamplingTests(unittest.TestCase):
    def test_account_correlating_delta_fields_are_removed(self) -> None:
        clean = sanitize_kalshi_public(
            {
                "type": "orderbook_delta",
                "msg": {
                    "market_ticker": "KXBTC15M-X",
                    "client_order_id": "private-order-id",
                    "subaccount": 3,
                    "side": "yes",
                },
            }
        )
        self.assertNotIn("client_order_id", clean["msg"])
        self.assertNotIn("subaccount", clean["msg"])
        self.assertEqual(clean["msg"]["side"], "yes")

    def test_evaluation_sample_marks_private_account_disabled(self) -> None:
        state = RuntimeState()
        now_ms = time.time_ns() // 1_000_000
        market = {
            "ticker": "KXBTC15M-TEST",
            "series_ticker": "KXBTC15M",
            "open_time": now_ms - 60_000,
            "close_time": now_ms + 60_000,
            "status": "active",
        }
        state.merge_market(market)
        sample = evaluation_sample(state, state.markets[market["ticker"]], now_ms)
        self.assertEqual(
            sample["source_statuses"]["kalshi-private-account"],
            "disabled_isolation",
        )
        self.assertEqual(
            sample["source_values"]["kalshi-private-account"],
            {"kind": "disabled_isolation"},
        )
        self.assertNotIn("orders", json.dumps(sample).lower())

    def test_status_contains_no_credential_fields(self) -> None:
        settings = load_settings(PROJECT / "config" / "recorder.toml")
        state = RuntimeState()
        document = status_document(settings, state, 0)
        encoded = json.dumps(document).lower()
        self.assertFalse(document["private_account_recording"])
        self.assertNotIn("signature", encoded)
        self.assertNotIn("key_id", encoded)
        self.assertNotIn("private_key", encoded)

    def test_stopped_state_is_not_overridden_by_stale_connections(self) -> None:
        settings = load_settings(PROJECT / "config" / "recorder.toml")
        state = RuntimeState(health="stopped")
        for source in ("kalshi", "coinbase", "kraken"):
            state.set_connection(source, "connected")
        self.assertEqual(status_document(settings, state, 0)["health"], "stopped")


if __name__ == "__main__":
    unittest.main()

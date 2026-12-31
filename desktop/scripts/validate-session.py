#!/usr/bin/env python3
"""Streaming integrity gate for a completed HYPE recorder session."""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path


REQUIRED = {
    "hype-kalshi-discovery.jsonl",
    "hype-kalshi-official-values.jsonl",
    "hype-kalshi-orderbook-delta.jsonl",
    "hype-kalshi-trades.jsonl",
    "hype-kalshi-hypeusd-rti.jsonl",
    "hype-gemini-book.jsonl",
    "hype-kraken-book.jsonl",
    "hype-coinbase-spot-rest.jsonl",
}


def utc(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def fail(checks: list[dict], name: str, detail: str) -> None:
    checks.append({"check": name, "pass": False, "detail": detail})


def passed(checks: list[dict], name: str, detail: str) -> None:
    checks.append({"check": name, "pass": True, "detail": detail})


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("session", type=Path)
    parser.add_argument("--minimum-hours", type=float, default=24.0)
    parser.add_argument("--output", type=Path, help="also write the JSON result to this path")
    args = parser.parse_args()
    session = args.session.resolve()
    checks: list[dict] = []
    metrics: dict = {"session": str(session), "files": {}}

    try:
        start = json.loads((session / "session-start.json").read_text())
        stop = json.loads((session / "session-stop.json").read_text())
    except (OSError, json.JSONDecodeError) as error:
        fail(checks, "complete_manifests", str(error))
        rendered = json.dumps({"pass": False, "checks": checks, "metrics": metrics}, indent=2, sort_keys=True)
        print(rendered)
        if args.output:
            args.output.write_text(rendered + "\n")
        return 1

    passed(checks, "complete_manifests", "session-start.json and session-stop.json parse")
    duration = (utc(stop["stopped_utc"]) - utc(start["started_utc"])).total_seconds()
    metrics["duration_seconds"] = duration
    if duration >= args.minimum_hours * 3600:
        passed(checks, "minimum_duration", f"{duration:.3f}s >= {args.minimum_hours:g}h")
    else:
        fail(checks, "minimum_duration", f"{duration:.3f}s < {args.minimum_hours:g}h")

    names = {path.name for path in session.glob("*.jsonl")}
    missing = sorted(REQUIRED - names)
    if missing:
        fail(checks, "required_sources", f"missing: {', '.join(missing)}")
    else:
        passed(checks, "required_sources", "all eight required sources present")
    dead_pyth = sorted(name for name in names if "pyth" in name.lower())
    if dead_pyth:
        fail(checks, "dead_hype_pyth_disabled", f"unexpected: {', '.join(dead_pyth)}")
    else:
        passed(checks, "dead_hype_pyth_disabled", "no unsupported HYPE Pyth stream")

    type_counts: dict[str, Counter] = defaultdict(Counter)
    connection_bounds: dict[str, dict[int, list[int]]] = defaultdict(dict)
    sequence_last: dict[tuple[str, int], int] = {}
    sequence_errors = 0
    placeholders = 0
    malformed = 0
    metadata_errors = 0
    receive_order_errors = 0
    rti_full = 0
    rti_values = 0
    rti_wrong_index = 0
    book_snapshots: set[tuple[int, str]] = set()
    book_tickers: set[str] = set()
    delta_before_snapshot = 0

    for path in sorted(session.glob("*.jsonl")):
        line_count = 0
        prior_receive = -1
        with path.open("r", encoding="utf-8") as handle:
            for line_number, line in enumerate(handle, 1):
                line_count += 1
                if "PLACEHOLDER" in line:
                    placeholders += 1
                try:
                    frame = json.loads(line)
                except json.JSONDecodeError:
                    malformed += 1
                    continue
                required_keys = {
                    "receive_unix_ns", "source_id", "group", "transport_id",
                    "connection_id", "sequence", "payload",
                }
                if not required_keys.issubset(frame) or frame.get("group") != "hype":
                    metadata_errors += 1
                    continue
                receive = int(frame["receive_unix_ns"])
                if receive < prior_receive:
                    receive_order_errors += 1
                prior_receive = receive
                connection = int(frame["connection_id"])
                bounds = connection_bounds[path.name].setdefault(connection, [receive, receive])
                bounds[1] = receive
                if str(frame["transport_id"]).startswith("ws"):
                    key = (path.name, connection)
                    expected = sequence_last.get(key, 0) + 1
                    if int(frame["sequence"]) != expected:
                        sequence_errors += 1
                    sequence_last[key] = int(frame["sequence"])

                payload = frame["payload"]
                kind = payload.get("type", "") if isinstance(payload, dict) else ""
                type_counts[path.name][kind] += 1
                if path.name == "hype-kalshi-hypeusd-rti.jsonl" and kind == "cfbenchmarks_value":
                    rti_values += 1
                    msg = payload.get("msg", {})
                    if msg.get("index_id") != "HYPEUSD_RTI":
                        rti_wrong_index += 1
                    if msg.get("avg_60s_data", {}).get("window_size") == 60:
                        rti_full += 1
                if path.name == "hype-kalshi-orderbook-delta.jsonl":
                    msg = payload.get("msg", {}) if isinstance(payload, dict) else {}
                    ticker = msg.get("market_ticker")
                    if ticker:
                        book_tickers.add(ticker)
                        key = (connection, ticker)
                        if kind == "orderbook_snapshot":
                            book_snapshots.add(key)
                        elif kind == "orderbook_delta" and key not in book_snapshots:
                            delta_before_snapshot += 1
        metrics["files"][path.name] = {"frames": line_count, "bytes": path.stat().st_size}

    for name, value in [
        ("jsonl_integrity", malformed),
        ("frame_metadata", metadata_errors),
        ("receive_clock_monotonic", receive_order_errors),
        ("websocket_sequence_continuity", sequence_errors),
        ("no_placeholder_markets", placeholders),
        ("snapshot_before_delta", delta_before_snapshot),
        ("rti_index_identity", rti_wrong_index),
    ]:
        if value:
            fail(checks, name, f"{value} violation(s)")
        else:
            passed(checks, name, "0 violations")

    if rti_values and rti_full:
        passed(checks, "rti_value_quality", f"{rti_values} values; {rti_full} full 60-second averages")
    else:
        fail(checks, "rti_value_quality", f"{rti_values} values; {rti_full} full 60-second averages")

    source_frame_failures = []
    for name in sorted(REQUIRED):
        count = metrics["files"].get(name, {}).get("frames", 0)
        if count == 0:
            source_frame_failures.append(name)
    if source_frame_failures:
        fail(checks, "nonempty_sources", f"empty: {', '.join(source_frame_failures)}")
    else:
        passed(checks, "nonempty_sources", "every required source recorded frames")

    rti_spans = [
        (last - first) / 1_000_000_000
        for first, last in connection_bounds.get("hype-kalshi-hypeusd-rti.jsonl", {}).values()
    ]
    metrics["rti_connection_spans_seconds"] = rti_spans
    if duration < 330 or max(rti_spans, default=0) > 310:
        passed(checks, "no_forced_five_minute_reconnect", f"max RTI connection span {max(rti_spans, default=0):.3f}s")
    else:
        fail(checks, "no_forced_five_minute_reconnect", f"max RTI connection span {max(rti_spans, default=0):.3f}s")

    metrics["book_tickers"] = sorted(book_tickers)
    if duration < 900 or len(book_tickers) >= 2:
        passed(checks, "market_rollover_coverage", f"{len(book_tickers)} distinct market ticker(s)")
    else:
        fail(checks, "market_rollover_coverage", f"only {len(book_tickers)} ticker over {duration:.1f}s")

    metrics["payload_type_counts"] = {name: dict(counts) for name, counts in sorted(type_counts.items())}
    protocol_errors = sum(counts.get("error", 0) for counts in type_counts.values())
    if protocol_errors:
        fail(checks, "protocol_errors", f"{protocol_errors} error frame(s)")
    else:
        passed(checks, "protocol_errors", "0 error frames")

    book_types = type_counts["hype-kalshi-orderbook-delta.jsonl"]
    semantic_failures = []
    if not book_types.get("orderbook_snapshot"):
        semantic_failures.append("orderbook snapshot")
    if not book_types.get("orderbook_delta"):
        semantic_failures.append("orderbook delta")
    if duration >= 3600 and not type_counts["hype-kalshi-trades.jsonl"].get("trade"):
        semantic_failures.append("trade")
    for name in [
        "hype-kalshi-official-values.jsonl",
        "hype-gemini-book.jsonl",
        "hype-kraken-book.jsonl",
        "hype-coinbase-spot-rest.jsonl",
    ]:
        if metrics["files"].get(name, {}).get("frames", 0) < 2:
            semantic_failures.append(f"multiple {name} frames")
    if semantic_failures:
        fail(checks, "source_semantics", f"missing: {', '.join(semantic_failures)}")
    else:
        passed(checks, "source_semantics", "RTI, book, trade-if-long, and vendor evidence present")

    counted_frames = sum(item["frames"] for item in metrics["files"].values())
    if counted_frames == int(stop.get("total_frames", -1)):
        passed(checks, "stop_manifest_frame_count", f"{counted_frames} frames")
    else:
        fail(checks, "stop_manifest_frame_count", f"files={counted_frames}; manifest={stop.get('total_frames')}")

    result = {"pass": all(item["pass"] for item in checks), "checks": checks, "metrics": metrics}
    rendered = json.dumps(result, indent=2, sort_keys=True)
    print(rendered)
    if args.output:
        args.output.write_text(rendered + "\n")
    return 0 if result["pass"] else 1


if __name__ == "__main__":
    sys.exit(main())

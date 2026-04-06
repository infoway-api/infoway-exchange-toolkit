"""
Orderbook Aggregator
====================

Reference implementation for exchange operators showing how to aggregate
order book data across multiple symbols using the Infoway REST API.

Fetches depth data for a list of symbols, merges order books, and calculates
key metrics: total bid/ask volume, spread, mid price, and book imbalance.

Usage:
    export INFOWAY_API_KEY="your_api_key"
    python aggregator.py
"""

from __future__ import annotations

import json
import logging
import os
import time
from dataclasses import dataclass
from typing import Any

from infoway import InfowayClient

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("aggregator")


@dataclass
class OrderbookLevel:
    """Single price level in an order book."""
    price: float
    volume: float
    order_count: int = 0


@dataclass
class AggregatedBook:
    """Aggregated order book for a single symbol."""
    symbol: str
    bids: list[OrderbookLevel]
    asks: list[OrderbookLevel]
    timestamp: int

    @property
    def best_bid(self) -> float:
        return self.bids[0].price if self.bids else 0.0

    @property
    def best_ask(self) -> float:
        return self.asks[0].price if self.asks else 0.0

    @property
    def mid_price(self) -> float:
        if self.best_bid > 0 and self.best_ask > 0:
            return (self.best_bid + self.best_ask) / 2
        return 0.0

    @property
    def spread(self) -> float:
        if self.best_bid > 0 and self.best_ask > 0:
            return self.best_ask - self.best_bid
        return 0.0

    @property
    def spread_bps(self) -> float:
        """Spread in basis points."""
        if self.mid_price > 0:
            return (self.spread / self.mid_price) * 10000
        return 0.0

    @property
    def total_bid_volume(self) -> float:
        return sum(level.volume for level in self.bids)

    @property
    def total_ask_volume(self) -> float:
        return sum(level.volume for level in self.asks)

    @property
    def book_imbalance(self) -> float:
        """Book imbalance ratio: >0 means more bid pressure, <0 means more ask pressure."""
        total = self.total_bid_volume + self.total_ask_volume
        if total == 0:
            return 0.0
        return (self.total_bid_volume - self.total_ask_volume) / total

    def summary(self) -> dict:
        return {
            "symbol": self.symbol,
            "best_bid": self.best_bid,
            "best_ask": self.best_ask,
            "mid_price": round(self.mid_price, 4),
            "spread": round(self.spread, 4),
            "spread_bps": round(self.spread_bps, 2),
            "total_bid_volume": round(self.total_bid_volume, 2),
            "total_ask_volume": round(self.total_ask_volume, 2),
            "book_imbalance": round(self.book_imbalance, 4),
            "bid_levels": len(self.bids),
            "ask_levels": len(self.asks),
        }


class OrderbookAggregator:
    """Aggregates order book depth data from Infoway for multiple symbols.

    Fetches depth data via the REST API, parses bid/ask levels, and computes
    aggregated metrics for each symbol.

    Example::

        aggregator = OrderbookAggregator(
            api_key=os.environ["INFOWAY_API_KEY"],
            business="stock",
        )

        books = aggregator.fetch(["AAPL.US", "TSLA.US", "700.HK"])

        for book in books:
            print(book.summary())

        # Cross-symbol analysis
        report = aggregator.cross_symbol_report(books)
        print(report)
    """

    def __init__(self, api_key: str, business: str = "stock"):
        """
        Args:
            api_key: Infoway API key.
            business: Business type - 'stock', 'crypto', or 'common'.
        """
        self._client = InfowayClient(api_key=api_key)
        self._business = business

    def fetch(self, symbols: list[str]) -> list[AggregatedBook]:
        """Fetch and parse order books for the given symbols.

        Args:
            symbols: List of symbol codes (e.g. ["AAPL.US", "TSLA.US"]).

        Returns:
            List of AggregatedBook instances, one per symbol.
        """
        codes = ",".join(symbols)
        logger.info("Fetching depth for %d symbols: %s", len(symbols), codes)

        client_map = {
            "stock": self._client.stock,
            "crypto": self._client.crypto,
            "common": self._client.common,
        }
        data_client = client_map.get(self._business)
        if data_client is None:
            raise ValueError(f"Unsupported business type: {self._business}")

        try:
            raw = data_client.get_depth(codes)
        except Exception as e:
            logger.error("Failed to fetch depth data: %s", e)
            return []

        return self._parse_response(raw)

    def _parse_response(self, raw: Any) -> list[AggregatedBook]:
        """Parse the raw API response into AggregatedBook objects."""
        books = []

        items = raw if isinstance(raw, list) else [raw]
        for item in items:
            if not isinstance(item, dict):
                continue

            symbol = item.get("code", item.get("symbol", "UNKNOWN"))
            timestamp = int(item.get("timestamp", 0))

            bids = self._parse_levels(item.get("bids", []))
            asks = self._parse_levels(item.get("asks", []))

            # Bids sorted descending by price, asks ascending
            bids.sort(key=lambda x: x.price, reverse=True)
            asks.sort(key=lambda x: x.price)

            books.append(AggregatedBook(
                symbol=symbol,
                bids=bids,
                asks=asks,
                timestamp=timestamp,
            ))

        return books

    def _parse_levels(self, levels: list) -> list[OrderbookLevel]:
        """Parse price levels from raw data."""
        parsed = []
        for level in levels:
            if isinstance(level, dict):
                parsed.append(OrderbookLevel(
                    price=float(level.get("price", 0)),
                    volume=float(level.get("volume", 0)),
                    order_count=int(level.get("orderCount", 0)),
                ))
            elif isinstance(level, (list, tuple)) and len(level) >= 2:
                parsed.append(OrderbookLevel(
                    price=float(level[0]),
                    volume=float(level[1]),
                    order_count=int(level[2]) if len(level) > 2 else 0,
                ))
        return parsed

    def cross_symbol_report(self, books: list[AggregatedBook]) -> dict:
        """Generate a cross-symbol analysis report.

        Args:
            books: List of AggregatedBook objects.

        Returns:
            Report dict with aggregate statistics.
        """
        if not books:
            return {"error": "No books to analyze"}

        report = {
            "timestamp": int(time.time()),
            "symbols_count": len(books),
            "symbols": [],
            "widest_spread": None,
            "tightest_spread": None,
            "most_liquid": None,
            "highest_imbalance": None,
        }

        summaries = [book.summary() for book in books]
        report["symbols"] = summaries

        # Find notable books
        valid = [s for s in summaries if s["spread_bps"] > 0]
        if valid:
            report["widest_spread"] = max(valid, key=lambda s: s["spread_bps"])["symbol"]
            report["tightest_spread"] = min(valid, key=lambda s: s["spread_bps"])["symbol"]

        liquid = [s for s in summaries if s["total_bid_volume"] + s["total_ask_volume"] > 0]
        if liquid:
            report["most_liquid"] = max(
                liquid, key=lambda s: s["total_bid_volume"] + s["total_ask_volume"]
            )["symbol"]

        imbalanced = [s for s in summaries if abs(s["book_imbalance"]) > 0]
        if imbalanced:
            report["highest_imbalance"] = max(
                imbalanced, key=lambda s: abs(s["book_imbalance"])
            )["symbol"]

        return report

    def close(self) -> None:
        """Release resources."""
        self._client.close()


# ---------------------------------------------------------------------------
# Demo entrypoint
# ---------------------------------------------------------------------------

def main():
    api_key = os.environ.get("INFOWAY_API_KEY", "YOUR_API_KEY")

    # Stock orderbook aggregation
    aggregator = OrderbookAggregator(api_key=api_key, business="stock")

    try:
        symbols = ["AAPL.US", "TSLA.US", "GOOGL.US", "700.HK", "9988.HK"]
        books = aggregator.fetch(symbols)

        print("\n--- Order Book Summaries ---")
        for book in books:
            print(json.dumps(book.summary(), indent=2))
            print()

        print("--- Cross-Symbol Report ---")
        report = aggregator.cross_symbol_report(books)
        print(json.dumps(report, indent=2))

    finally:
        aggregator.close()

    # Crypto orderbook aggregation
    print("\n\n=== Crypto Orderbooks ===\n")
    crypto_agg = OrderbookAggregator(api_key=api_key, business="crypto")

    try:
        crypto_symbols = ["BTCUSDT", "ETHUSDT", "SOLUSDT"]
        crypto_books = crypto_agg.fetch(crypto_symbols)

        for book in crypto_books:
            print(json.dumps(book.summary(), indent=2))
            print()

    finally:
        crypto_agg.close()


if __name__ == "__main__":
    main()

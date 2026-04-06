"""
K-line Data Warehouse
=====================

Reference implementation for exchange operators showing how to build a local
K-line (candlestick) data warehouse using the Infoway SDK and SQLite.

Downloads daily klines via the REST API, stores them in a local SQLite
database, supports incremental updates (only fetches data newer than the
latest stored record), and provides date-range queries.

Usage:
    export INFOWAY_API_KEY="your_api_key"
    python warehouse.py
"""

from __future__ import annotations

import json
import logging
import os
import sqlite3
import time
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Generator

from infoway import InfowayClient
from infoway._types import KlineType

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("warehouse")


@dataclass
class KlineRecord:
    """Single candlestick record."""
    symbol: str
    timestamp: int
    open: float
    high: float
    low: float
    close: float
    volume: float

    @property
    def datetime(self) -> datetime:
        return datetime.fromtimestamp(self.timestamp)

    def to_dict(self) -> dict:
        return {
            "symbol": self.symbol,
            "timestamp": self.timestamp,
            "datetime": self.datetime.isoformat(),
            "open": self.open,
            "high": self.high,
            "low": self.low,
            "close": self.close,
            "volume": self.volume,
        }


class KlineDataWarehouse:
    """Local K-line data warehouse backed by SQLite.

    Downloads candlestick data from Infoway and stores it in a local SQLite
    database with automatic deduplication. Supports incremental updates and
    date-range queries.

    Example::

        warehouse = KlineDataWarehouse(
            api_key=os.environ["INFOWAY_API_KEY"],
            db_path="kline_warehouse.db",
        )

        # Download daily klines for a symbol
        warehouse.sync("AAPL.US", kline_type=KlineType.DAY, count=365)

        # Query stored data
        records = warehouse.query("AAPL.US", start_date="2025-01-01", end_date="2025-12-31")
        for r in records:
            print(r.to_dict())

        # List all stored symbols
        symbols = warehouse.list_symbols()
        print(symbols)

        warehouse.close()
    """

    def __init__(
        self,
        api_key: str,
        db_path: str = "kline_warehouse.db",
        business: str = "stock",
    ):
        self._client = InfowayClient(api_key=api_key)
        self._business = business
        self._db_path = db_path
        self._conn = sqlite3.connect(db_path)
        self._init_db()

    def _init_db(self) -> None:
        """Create the kline table if it does not exist."""
        self._conn.execute("""
            CREATE TABLE IF NOT EXISTS klines (
                symbol TEXT NOT NULL,
                timestamp INTEGER NOT NULL,
                open REAL NOT NULL,
                high REAL NOT NULL,
                low REAL NOT NULL,
                close REAL NOT NULL,
                volume REAL NOT NULL,
                PRIMARY KEY (symbol, timestamp)
            )
        """)
        self._conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_klines_symbol
            ON klines (symbol)
        """)
        self._conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_klines_symbol_ts
            ON klines (symbol, timestamp)
        """)
        self._conn.commit()
        logger.info("Database initialized: %s", self._db_path)

    def sync(
        self,
        symbol: str,
        kline_type: int = KlineType.DAY,
        count: int = 365,
    ) -> int:
        """Download klines for a symbol and store them incrementally.

        Only fetches new data if records already exist for the symbol.

        Args:
            symbol: Symbol code (e.g. "AAPL.US").
            kline_type: K-line interval type (default: daily).
            count: Max number of candles to request.

        Returns:
            Number of new records inserted.
        """
        logger.info("Syncing %s (type=%d, count=%d)", symbol, kline_type, count)

        client_map = {
            "stock": self._client.stock,
            "crypto": self._client.crypto,
            "common": self._client.common,
        }
        data_client = client_map.get(self._business)
        if data_client is None:
            raise ValueError(f"Unsupported business type: {self._business}")

        try:
            raw = data_client.get_kline(symbol, kline_type=kline_type, count=count)
        except Exception as e:
            logger.error("Failed to fetch klines for %s: %s", symbol, e)
            return 0

        records = self._parse_klines(symbol, raw)
        if not records:
            logger.warning("No kline data returned for %s", symbol)
            return 0

        # Get the latest timestamp we already have
        latest_ts = self._get_latest_timestamp(symbol)

        # Filter to only new records
        if latest_ts:
            new_records = [r for r in records if r.timestamp > latest_ts]
        else:
            new_records = records

        if not new_records:
            logger.info("No new records for %s (latest=%d)", symbol, latest_ts or 0)
            return 0

        # Insert with ON CONFLICT for safety
        inserted = 0
        for record in new_records:
            try:
                self._conn.execute(
                    """
                    INSERT OR REPLACE INTO klines
                        (symbol, timestamp, open, high, low, close, volume)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        record.symbol,
                        record.timestamp,
                        record.open,
                        record.high,
                        record.low,
                        record.close,
                        record.volume,
                    ),
                )
                inserted += 1
            except Exception as e:
                logger.error("Insert error for %s@%d: %s", symbol, record.timestamp, e)

        self._conn.commit()
        logger.info(
            "Synced %s: %d new records (total fetched: %d)",
            symbol,
            inserted,
            len(records),
        )
        return inserted

    def sync_batch(
        self,
        symbols: list[str],
        kline_type: int = KlineType.DAY,
        count: int = 365,
    ) -> dict[str, int]:
        """Sync multiple symbols.

        Args:
            symbols: List of symbol codes.
            kline_type: K-line interval type.
            count: Max candles per symbol.

        Returns:
            Dict mapping symbol to number of new records inserted.
        """
        results = {}
        for symbol in symbols:
            results[symbol] = self.sync(symbol, kline_type=kline_type, count=count)
            # Small delay to avoid rate limiting
            time.sleep(0.5)
        return results

    def query(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        limit: int | None = None,
    ) -> list[KlineRecord]:
        """Query stored kline data for a symbol.

        Args:
            symbol: Symbol code.
            start_date: Start date string (YYYY-MM-DD), inclusive.
            end_date: End date string (YYYY-MM-DD), inclusive.
            limit: Max number of records to return.

        Returns:
            List of KlineRecord objects ordered by timestamp ascending.
        """
        sql = "SELECT symbol, timestamp, open, high, low, close, volume FROM klines WHERE symbol = ?"
        params: list[Any] = [symbol]

        if start_date:
            start_ts = int(datetime.strptime(start_date, "%Y-%m-%d").timestamp())
            sql += " AND timestamp >= ?"
            params.append(start_ts)

        if end_date:
            # End of day
            end_dt = datetime.strptime(end_date, "%Y-%m-%d") + timedelta(days=1)
            end_ts = int(end_dt.timestamp())
            sql += " AND timestamp < ?"
            params.append(end_ts)

        sql += " ORDER BY timestamp ASC"

        if limit:
            sql += " LIMIT ?"
            params.append(limit)

        cursor = self._conn.execute(sql, params)
        return [
            KlineRecord(
                symbol=row[0],
                timestamp=row[1],
                open=row[2],
                high=row[3],
                low=row[4],
                close=row[5],
                volume=row[6],
            )
            for row in cursor.fetchall()
        ]

    def list_symbols(self) -> list[dict]:
        """List all symbols stored in the warehouse with record counts.

        Returns:
            List of dicts with symbol, count, earliest, and latest timestamps.
        """
        cursor = self._conn.execute("""
            SELECT symbol,
                   COUNT(*) as cnt,
                   MIN(timestamp) as earliest,
                   MAX(timestamp) as latest
            FROM klines
            GROUP BY symbol
            ORDER BY symbol
        """)
        return [
            {
                "symbol": row[0],
                "record_count": row[1],
                "earliest": datetime.fromtimestamp(row[2]).isoformat() if row[2] else None,
                "latest": datetime.fromtimestamp(row[3]).isoformat() if row[3] else None,
            }
            for row in cursor.fetchall()
        ]

    def delete_symbol(self, symbol: str) -> int:
        """Delete all kline data for a symbol.

        Args:
            symbol: Symbol code to delete.

        Returns:
            Number of records deleted.
        """
        cursor = self._conn.execute("DELETE FROM klines WHERE symbol = ?", (symbol,))
        self._conn.commit()
        deleted = cursor.rowcount
        logger.info("Deleted %d records for %s", deleted, symbol)
        return deleted

    def close(self) -> None:
        """Close database and API client connections."""
        self._conn.close()
        self._client.close()
        logger.info("Warehouse closed")

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    def _get_latest_timestamp(self, symbol: str) -> int | None:
        """Get the latest stored timestamp for a symbol."""
        cursor = self._conn.execute(
            "SELECT MAX(timestamp) FROM klines WHERE symbol = ?",
            (symbol,),
        )
        row = cursor.fetchone()
        return row[0] if row and row[0] else None

    def _parse_klines(self, symbol: str, raw: Any) -> list[KlineRecord]:
        """Parse raw API response into KlineRecord objects."""
        records = []

        # Handle different response shapes
        items = raw if isinstance(raw, list) else [raw]
        for item in items:
            if not isinstance(item, dict):
                continue

            # The response may wrap klines in a list under "klines" or directly
            kline_list = item.get("klines", item.get("data", [item]))
            if not isinstance(kline_list, list):
                kline_list = [kline_list]

            code = item.get("code", symbol)

            for kline in kline_list:
                if not isinstance(kline, dict):
                    continue
                try:
                    records.append(KlineRecord(
                        symbol=code,
                        timestamp=int(kline.get("timestamp", kline.get("t", 0))),
                        open=float(kline.get("open", kline.get("o", 0))),
                        high=float(kline.get("high", kline.get("h", 0))),
                        low=float(kline.get("low", kline.get("l", 0))),
                        close=float(kline.get("close", kline.get("c", 0))),
                        volume=float(kline.get("volume", kline.get("v", 0))),
                    ))
                except (ValueError, TypeError) as e:
                    logger.warning("Failed to parse kline record: %s", e)

        return records


# ---------------------------------------------------------------------------
# Demo entrypoint
# ---------------------------------------------------------------------------

def main():
    api_key = os.environ.get("INFOWAY_API_KEY", "YOUR_API_KEY")

    warehouse = KlineDataWarehouse(
        api_key=api_key,
        db_path="kline_warehouse.db",
        business="stock",
    )

    try:
        # Sync stock klines
        print("=== Syncing Stock K-lines ===\n")
        stock_symbols = ["AAPL.US", "TSLA.US", "700.HK", "9988.HK"]
        results = warehouse.sync_batch(stock_symbols, kline_type=KlineType.DAY, count=100)
        for sym, count in results.items():
            print(f"  {sym}: {count} new records")

        # Show stored symbols
        print("\n=== Warehouse Contents ===")
        for info in warehouse.list_symbols():
            print(
                f"  {info['symbol']}: {info['record_count']} records "
                f"({info['earliest']} to {info['latest']})"
            )

        # Query example
        print("\n=== Sample Query: AAPL.US ===")
        records = warehouse.query("AAPL.US", limit=5)
        for r in records:
            print(f"  {r.datetime.strftime('%Y-%m-%d')}  O={r.open:.2f}  H={r.high:.2f}  L={r.low:.2f}  C={r.close:.2f}  V={r.volume:.0f}")

    finally:
        warehouse.close()

    # Crypto example
    print("\n\n=== Syncing Crypto K-lines ===\n")
    crypto_wh = KlineDataWarehouse(
        api_key=api_key,
        db_path="kline_warehouse.db",
        business="crypto",
    )

    try:
        crypto_results = crypto_wh.sync_batch(
            ["BTCUSDT", "ETHUSDT"],
            kline_type=KlineType.DAY,
            count=100,
        )
        for sym, count in crypto_results.items():
            print(f"  {sym}: {count} new records")

        print("\n=== All Warehouse Contents ===")
        for info in crypto_wh.list_symbols():
            print(
                f"  {info['symbol']}: {info['record_count']} records "
                f"({info['earliest']} to {info['latest']})"
            )
    finally:
        crypto_wh.close()


if __name__ == "__main__":
    main()

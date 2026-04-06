"""
Plate Data Service
==================

Reference implementation for exchange operators showing how to build an
in-memory sector/plate data cache backed by Infoway REST APIs.

The service periodically refreshes industry and concept plate data, stores
results with a configurable TTL, and provides a simple get() interface for
downstream consumers.

Usage:
    export INFOWAY_API_KEY="your_api_key"
    python service.py
"""

from __future__ import annotations

import json
import logging
import os
import threading
import time
from dataclasses import dataclass, field
from typing import Any

from infoway import InfowayClient

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("plate_service")


@dataclass
class CacheEntry:
    """Single cache entry with TTL tracking."""
    data: Any
    fetched_at: float
    ttl_seconds: float

    @property
    def is_expired(self) -> bool:
        return (time.time() - self.fetched_at) > self.ttl_seconds


class PlateDataService:
    """In-memory plate data service with automatic background refresh.

    Periodically fetches industry and concept plate data from Infoway,
    caches results with a configurable TTL, and serves queries from cache.

    Example::

        service = PlateDataService(api_key=os.environ["INFOWAY_API_KEY"])
        service.start()

        # Get US industry plates
        industries = service.get("industry", "US")

        # Get HK concept plates
        concepts = service.get("concept", "HK")

        # Get plate members
        members = service.get_members("BK1001.HK")

        service.stop()
    """

    DEFAULT_MARKETS = ("US", "HK", "CN")
    DEFAULT_TTL = 300  # 5 minutes
    DEFAULT_REFRESH_INTERVAL = 240  # 4 minutes (refresh before TTL expires)

    def __init__(
        self,
        api_key: str,
        markets: tuple[str, ...] | None = None,
        ttl_seconds: float = DEFAULT_TTL,
        refresh_interval: float = DEFAULT_REFRESH_INTERVAL,
        industry_limit: int = 200,
        concept_limit: int = 100,
    ):
        self._client = InfowayClient(api_key=api_key)
        self._markets = markets or self.DEFAULT_MARKETS
        self._ttl = ttl_seconds
        self._refresh_interval = refresh_interval
        self._industry_limit = industry_limit
        self._concept_limit = concept_limit

        self._cache: dict[str, CacheEntry] = {}
        self._lock = threading.RLock()
        self._refresh_thread: threading.Thread | None = None
        self._running = False

    def start(self) -> None:
        """Start the background refresh loop."""
        if self._running:
            return
        self._running = True
        logger.info(
            "Starting plate data service for markets: %s (TTL=%ds, refresh=%ds)",
            ", ".join(self._markets),
            self._ttl,
            self._refresh_interval,
        )
        # Initial fetch (blocking)
        self._refresh_all()

        # Start background refresh
        self._refresh_thread = threading.Thread(
            target=self._refresh_loop, daemon=True, name="plate-refresh"
        )
        self._refresh_thread.start()

    def stop(self) -> None:
        """Stop the background refresh loop and release resources."""
        self._running = False
        if self._refresh_thread:
            self._refresh_thread.join(timeout=5)
        self._client.close()
        logger.info("Plate data service stopped")

    def get(self, plate_type: str, market: str) -> Any | None:
        """Get cached plate data.

        Args:
            plate_type: Either 'industry' or 'concept'.
            market: Market code (e.g. 'US', 'HK', 'CN').

        Returns:
            Cached plate data, or None if not available.
        """
        key = f"{plate_type}:{market}"
        with self._lock:
            entry = self._cache.get(key)
            if entry is None:
                logger.warning("Cache miss for %s", key)
                return None
            if entry.is_expired:
                logger.warning("Cache expired for %s", key)
                # Return stale data but trigger refresh
                return entry.data
            return entry.data

    def get_members(self, plate_symbol: str, offset: int = 0, limit: int = 50) -> Any | None:
        """Get plate members (fetched on-demand, not cached).

        Args:
            plate_symbol: Plate symbol code (e.g. "BK1001.HK").
            offset: Pagination offset.
            limit: Max number of results.

        Returns:
            Plate member data.
        """
        try:
            return self._client.plate.get_members(plate_symbol, offset=offset, limit=limit)
        except Exception as e:
            logger.error("Failed to fetch members for %s: %s", plate_symbol, e)
            return None

    def get_chart(self, market: str, limit: int = 50) -> Any | None:
        """Get plate chart data (fetched on-demand).

        Args:
            market: Market code.
            limit: Max number of results.

        Returns:
            Chart data.
        """
        try:
            return self._client.plate.get_chart(market, limit=limit)
        except Exception as e:
            logger.error("Failed to fetch chart for %s: %s", market, e)
            return None

    @property
    def cache_keys(self) -> list[str]:
        """List all keys currently in the cache."""
        with self._lock:
            return list(self._cache.keys())

    @property
    def cache_stats(self) -> dict:
        """Return cache statistics."""
        with self._lock:
            total = len(self._cache)
            expired = sum(1 for e in self._cache.values() if e.is_expired)
            return {
                "total_entries": total,
                "expired_entries": expired,
                "valid_entries": total - expired,
                "markets": list(self._markets),
            }

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    def _refresh_loop(self) -> None:
        """Background loop that refreshes all plate data."""
        while self._running:
            time.sleep(self._refresh_interval)
            if not self._running:
                break
            self._refresh_all()

    def _refresh_all(self) -> None:
        """Refresh all plate data for all configured markets."""
        for market in self._markets:
            self._fetch_and_cache("industry", market)
            self._fetch_and_cache("concept", market)

    def _fetch_and_cache(self, plate_type: str, market: str) -> None:
        """Fetch plate data from API and store in cache."""
        key = f"{plate_type}:{market}"
        try:
            if plate_type == "industry":
                data = self._client.plate.get_industry(market, limit=self._industry_limit)
            elif plate_type == "concept":
                data = self._client.plate.get_concept(market, limit=self._concept_limit)
            else:
                logger.error("Unknown plate type: %s", plate_type)
                return

            with self._lock:
                self._cache[key] = CacheEntry(
                    data=data,
                    fetched_at=time.time(),
                    ttl_seconds=self._ttl,
                )
            logger.info("Refreshed %s (entries: %s)", key, _count(data))
        except Exception as e:
            logger.error("Failed to refresh %s: %s", key, e)


def _count(data: Any) -> str:
    """Safely count items in API response."""
    if isinstance(data, list):
        return str(len(data))
    if isinstance(data, dict) and "data" in data:
        inner = data["data"]
        if isinstance(inner, list):
            return str(len(inner))
    return "?"


# ---------------------------------------------------------------------------
# Demo entrypoint
# ---------------------------------------------------------------------------

def main():
    api_key = os.environ.get("INFOWAY_API_KEY", "YOUR_API_KEY")

    service = PlateDataService(
        api_key=api_key,
        markets=("US", "HK"),
        ttl_seconds=300,
        refresh_interval=240,
    )

    try:
        service.start()

        # Display cached data
        print("\n--- Industry Plates (US) ---")
        us_industry = service.get("industry", "US")
        if us_industry:
            print(json.dumps(us_industry, indent=2, ensure_ascii=False)[:500])

        print("\n--- Concept Plates (HK) ---")
        hk_concepts = service.get("concept", "HK")
        if hk_concepts:
            print(json.dumps(hk_concepts, indent=2, ensure_ascii=False)[:500])

        print("\n--- Cache Stats ---")
        print(json.dumps(service.cache_stats, indent=2))

        # Keep service running for demonstration
        print("\nService running. Press Ctrl+C to stop.\n")
        while True:
            time.sleep(10)
    except KeyboardInterrupt:
        pass
    finally:
        service.stop()


if __name__ == "__main__":
    main()

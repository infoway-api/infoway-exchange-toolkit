"""
Multi-Market WebSocket Gateway
==============================

Reference implementation for exchange operators showing how to build a unified
real-time market data gateway using Infoway WebSocket feeds.

The gateway creates separate WebSocket connections for stock, crypto, and common
data feeds, aggregates incoming trades into a single unified handler, and
supports subscribing by business type.

Usage:
    export INFOWAY_API_KEY="your_api_key"
    python gateway.py
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
import time
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Any, Callable, Awaitable

from infoway.ws import InfowayWebSocket

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("gateway")


@dataclass
class TradeEvent:
    """Normalized trade event from any market."""
    symbol: str
    price: float
    volume: float
    timestamp: int
    business: str
    raw: dict


@dataclass
class GatewayStats:
    """Runtime statistics for the gateway."""
    trades_received: dict[str, int] = field(default_factory=lambda: defaultdict(int))
    depth_updates: dict[str, int] = field(default_factory=lambda: defaultdict(int))
    last_trade_time: dict[str, float] = field(default_factory=dict)
    start_time: float = field(default_factory=time.time)

    @property
    def uptime_seconds(self) -> float:
        return time.time() - self.start_time

    def summary(self) -> dict:
        return {
            "uptime_seconds": round(self.uptime_seconds, 1),
            "total_trades": sum(self.trades_received.values()),
            "trades_by_business": dict(self.trades_received),
            "depth_updates_by_business": dict(self.depth_updates),
        }


class MarketDataGateway:
    """Multi-market WebSocket gateway that aggregates real-time data feeds.

    Creates WebSocket connections for stock, crypto, and common business types,
    normalizes incoming data, and dispatches to registered handlers.

    Example::

        gateway = MarketDataGateway(api_key=os.environ["INFOWAY_API_KEY"])

        async def on_trade(event: TradeEvent):
            print(f"Trade: {event.symbol} @ {event.price}")

        gateway.on_trade = on_trade

        gateway.subscribe_trades("stock", "AAPL.US,TSLA.US")
        gateway.subscribe_trades("crypto", "BTCUSDT,ETHUSDT")

        await gateway.start()
    """

    SUPPORTED_BUSINESSES = ("stock", "crypto", "common")

    def __init__(
        self,
        api_key: str,
        businesses: list[str] | None = None,
        max_reconnect_attempts: int | None = None,
    ):
        self._api_key = api_key
        self._businesses = businesses or list(self.SUPPORTED_BUSINESSES)
        self._max_reconnect = max_reconnect_attempts
        self._connections: dict[str, InfowayWebSocket] = {}
        self._pending_subscriptions: dict[str, dict[str, list[str]]] = defaultdict(
            lambda: defaultdict(list)
        )
        self._stats = GatewayStats()
        self._running = False

        # User-facing callbacks
        self.on_trade: Callable[[TradeEvent], Awaitable[None]] | None = None
        self.on_depth: Callable[[dict], Awaitable[None]] | None = None
        self.on_kline: Callable[[dict], Awaitable[None]] | None = None

    def subscribe_trades(self, business: str, codes: str) -> None:
        """Queue a trade subscription for a given business type.

        Args:
            business: One of 'stock', 'crypto', 'common'.
            codes: Comma-separated symbol codes (e.g. "AAPL.US,TSLA.US").
        """
        if business not in self.SUPPORTED_BUSINESSES:
            raise ValueError(f"Unsupported business: {business}")
        self._pending_subscriptions[business]["trade"].append(codes)

    def subscribe_depth(self, business: str, codes: str) -> None:
        """Queue a depth subscription for a given business type."""
        if business not in self.SUPPORTED_BUSINESSES:
            raise ValueError(f"Unsupported business: {business}")
        self._pending_subscriptions[business]["depth"].append(codes)

    def subscribe_klines(self, business: str, codes: str) -> None:
        """Queue a kline subscription for a given business type."""
        if business not in self.SUPPORTED_BUSINESSES:
            raise ValueError(f"Unsupported business: {business}")
        self._pending_subscriptions[business]["kline"].append(codes)

    async def start(self) -> None:
        """Start all WebSocket connections and begin processing data."""
        self._running = True
        logger.info(
            "Starting gateway for businesses: %s",
            ", ".join(self._businesses),
        )

        tasks = []
        for business in self._businesses:
            if business not in self._pending_subscriptions:
                continue
            ws = InfowayWebSocket(
                api_key=self._api_key,
                business=business,
                max_reconnect_attempts=self._max_reconnect,
            )
            ws.on_trade = self._make_trade_handler(business)
            ws.on_depth = self._make_depth_handler(business)
            ws.on_kline = self._make_kline_handler(business)
            ws.on_reconnect = self._make_reconnect_handler(business)
            ws.on_disconnect = self._make_disconnect_handler(business)

            self._connections[business] = ws
            tasks.append(self._run_connection(business, ws))

        if not tasks:
            logger.warning("No subscriptions queued - nothing to connect")
            return

        await asyncio.gather(*tasks)

    async def _run_connection(self, business: str, ws: InfowayWebSocket) -> None:
        """Connect a single WebSocket and apply pending subscriptions."""
        # The connect() call will block; subscriptions are applied once connected
        # via the _apply_subscriptions coroutine running in parallel.
        connect_task = asyncio.create_task(ws.connect())
        # Small delay to allow WS handshake before subscribing
        await asyncio.sleep(2)
        await self._apply_subscriptions(business, ws)
        await connect_task

    async def _apply_subscriptions(self, business: str, ws: InfowayWebSocket) -> None:
        """Apply all pending subscriptions for a business type."""
        subs = self._pending_subscriptions.get(business, {})
        for sub_type, code_lists in subs.items():
            codes = ",".join(code_lists)
            if sub_type == "trade":
                await ws.subscribe_trade(codes)
                logger.info("[%s] Subscribed to trades: %s", business, codes)
            elif sub_type == "depth":
                await ws.subscribe_depth(codes)
                logger.info("[%s] Subscribed to depth: %s", business, codes)
            elif sub_type == "kline":
                await ws.subscribe_kline(codes)
                logger.info("[%s] Subscribed to klines: %s", business, codes)

    def _make_trade_handler(self, business: str):
        async def handler(msg: dict) -> None:
            self._stats.trades_received[business] += 1
            self._stats.last_trade_time[business] = time.time()

            data = msg.get("data", {})
            event = TradeEvent(
                symbol=data.get("code", ""),
                price=float(data.get("price", 0)),
                volume=float(data.get("volume", 0)),
                timestamp=int(data.get("timestamp", 0)),
                business=business,
                raw=msg,
            )

            if self.on_trade:
                await self.on_trade(event)

        return handler

    def _make_depth_handler(self, business: str):
        async def handler(msg: dict) -> None:
            self._stats.depth_updates[business] += 1
            if self.on_depth:
                await self.on_depth(msg)

        return handler

    def _make_kline_handler(self, business: str):
        async def handler(msg: dict) -> None:
            if self.on_kline:
                await self.on_kline(msg)

        return handler

    def _make_reconnect_handler(self, business: str):
        async def handler() -> None:
            logger.info("[%s] Reconnected", business)

        return handler

    def _make_disconnect_handler(self, business: str):
        async def handler() -> None:
            logger.warning("[%s] Disconnected", business)

        return handler

    async def stop(self) -> None:
        """Gracefully shut down all connections."""
        self._running = False
        logger.info("Shutting down gateway...")
        for business, ws in self._connections.items():
            logger.info("Closing %s connection", business)
            await ws.close()
        self._connections.clear()
        logger.info("Gateway stopped. Stats: %s", json.dumps(self._stats.summary()))

    @property
    def stats(self) -> GatewayStats:
        """Access runtime statistics."""
        return self._stats


# ---------------------------------------------------------------------------
# Demo entrypoint
# ---------------------------------------------------------------------------

async def main():
    api_key = os.environ.get("INFOWAY_API_KEY", "YOUR_API_KEY")

    gateway = MarketDataGateway(api_key=api_key)

    # Register a unified trade handler that prints all trades
    async def handle_trade(event: TradeEvent):
        logger.info(
            "[%s] %s  price=%.4f  vol=%.4f  ts=%d",
            event.business,
            event.symbol,
            event.price,
            event.volume,
            event.timestamp,
        )

    gateway.on_trade = handle_trade

    # Subscribe to stock trades
    gateway.subscribe_trades("stock", "AAPL.US,TSLA.US,700.HK")

    # Subscribe to crypto trades
    gateway.subscribe_trades("crypto", "BTCUSDT,ETHUSDT")

    # Subscribe to common trades
    gateway.subscribe_trades("common", "EURUSD")

    # Handle graceful shutdown
    loop = asyncio.get_event_loop()
    stop_event = asyncio.Event()

    def signal_handler():
        stop_event.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, signal_handler)

    # Run gateway with periodic stats reporting
    async def stats_reporter():
        while not stop_event.is_set():
            await asyncio.sleep(60)
            logger.info("Stats: %s", json.dumps(gateway.stats.summary()))

    try:
        gateway_task = asyncio.create_task(gateway.start())
        reporter_task = asyncio.create_task(stats_reporter())

        await stop_event.wait()

        reporter_task.cancel()
        await gateway.stop()
    except Exception as e:
        logger.error("Gateway error: %s", e)
        await gateway.stop()


if __name__ == "__main__":
    asyncio.run(main())

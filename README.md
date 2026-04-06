# Infoway Exchange Toolkit

Reference implementations for exchange operators showing how to integrate Infoway real-time financial data into exchange infrastructure.

---

# Infoway 交易所集成工具包

面向交易所运营商的参考实现，展示如何将 Infoway 实时金融数据集成到交易所基础设施中。

---

## Prerequisites / 前置条件

- Python 3.10+ / Java 17+
- An Infoway API key ([Get your free API key at infoway.io -- 7-day free trial](https://infoway.io))
- 一个 Infoway API 密钥（[在 infoway.io 获取免费 API 密钥 -- 7 天免费试用](https://infoway.io)）

```bash
pip install infoway-sdk
export INFOWAY_API_KEY="your_api_key"
```

---

## Python Examples / Python 示例

### 1. Multi-Market WebSocket Gateway / 多市场 WebSocket 网关

**`examples/market_data_gateway/gateway.py`**

A unified real-time market data gateway that creates WebSocket connections for stock, crypto, and common data feeds, aggregates incoming trades into a single handler, and supports subscribing by business type.

多市场实时数据网关，为股票、加密货币和通用数据创建 WebSocket 连接，将交易数据聚合到统一处理器中，支持按业务类型订阅。

**Key features / 主要功能:**
- Separate WS connections per business type (stock, crypto, common)
- Unified `TradeEvent` normalization across all markets
- Runtime statistics tracking (trades/s, uptime, per-market counts)
- Graceful shutdown with signal handling

```bash
python examples/market_data_gateway/gateway.py
```

```python
from examples.market_data_gateway.gateway import MarketDataGateway, TradeEvent

gateway = MarketDataGateway(api_key=os.environ["INFOWAY_API_KEY"])

async def on_trade(event: TradeEvent):
    print(f"[{event.business}] {event.symbol} @ {event.price}")

gateway.on_trade = on_trade
gateway.subscribe_trades("stock", "AAPL.US,TSLA.US")
gateway.subscribe_trades("crypto", "BTCUSDT,ETHUSDT")

await gateway.start()
```

---

### 2. Plate Data Service / 板块数据服务

**`examples/plate_data_service/service.py`**

An in-memory plate (sector) data cache with automatic background refresh. Periodically fetches industry and concept plate data via the Infoway REST API, stores with configurable TTL, and serves queries from cache.

带自动后台刷新的内存板块数据缓存服务。定期通过 Infoway REST API 获取行业和概念板块数据，以可配置 TTL 存储，从缓存中提供查询服务。

**Key features / 主要功能:**
- Background thread refreshes data before TTL expiry
- Thread-safe cache with `RLock`
- Supports industry, concept, and member queries
- Cache statistics and monitoring

```bash
python examples/plate_data_service/service.py
```

```python
from examples.plate_data_service.service import PlateDataService

service = PlateDataService(api_key=os.environ["INFOWAY_API_KEY"])
service.start()

industries = service.get("industry", "US")
concepts = service.get("concept", "HK")
members = service.get_members("BK1001.HK")

service.stop()
```

---

### 3. Orderbook Aggregator / 订单簿聚合器

**`examples/orderbook_aggregator/aggregator.py`**

Aggregates order book depth data across multiple symbols. Fetches bid/ask levels via the REST API, computes spread, mid price, total volume, and book imbalance for each symbol. Includes cross-symbol analysis.

跨多个标的的订单簿深度数据聚合器。通过 REST API 获取买卖盘数据，计算价差、中间价、总量和订单簿失衡度。支持跨标的分析。

**Key features / 主要功能:**
- Supports stock, crypto, and common business types
- Calculates spread (absolute and basis points), mid price, book imbalance
- Cross-symbol comparison (widest/tightest spread, most liquid, highest imbalance)
- Handles multiple response formats from the API

```bash
python examples/orderbook_aggregator/aggregator.py
```

```python
from examples.orderbook_aggregator.aggregator import OrderbookAggregator

aggregator = OrderbookAggregator(api_key=os.environ["INFOWAY_API_KEY"], business="stock")
books = aggregator.fetch(["AAPL.US", "TSLA.US", "700.HK"])

for book in books:
    print(f"{book.symbol}: mid={book.mid_price:.2f}, spread={book.spread_bps:.1f}bps")

report = aggregator.cross_symbol_report(books)
aggregator.close()
```

---

### 4. K-line Data Warehouse / K线数据仓库

**`examples/kline_data_warehouse/warehouse.py`**

A local K-line (candlestick) data warehouse backed by SQLite. Downloads daily klines via the SDK, stores with automatic deduplication, supports incremental updates (only fetches newer data), and provides date-range queries.

基于 SQLite 的本地 K 线（蜡烛图）数据仓库。通过 SDK 下载日 K 线数据，自动去重存储，支持增量更新（仅获取较新数据），提供日期范围查询。

**Key features / 主要功能:**
- SQLite storage with `(symbol, timestamp)` primary key for deduplication
- Incremental sync: only downloads data newer than what is already stored
- Batch sync for multiple symbols with rate-limit protection
- Date-range queries, symbol listing, and record management

```bash
python examples/kline_data_warehouse/warehouse.py
```

```python
from examples.kline_data_warehouse.warehouse import KlineDataWarehouse
from infoway._types import KlineType

warehouse = KlineDataWarehouse(api_key=os.environ["INFOWAY_API_KEY"])

warehouse.sync("AAPL.US", kline_type=KlineType.DAY, count=365)
records = warehouse.query("AAPL.US", start_date="2025-01-01", end_date="2025-12-31")

for r in records:
    print(f"{r.datetime:%Y-%m-%d}  O={r.open:.2f}  C={r.close:.2f}  V={r.volume:.0f}")

warehouse.close()
```

---

## Java Examples / Java 示例

### Setup / 设置

```bash
cd java-examples
mvn compile
```

### 1. WebSocket Gateway / WebSocket 网关

**`java-examples/src/main/java/io/infoway/examples/WebSocketGateway.java`**

A Java WebSocket gateway that connects to stock and crypto feeds, subscribes to trade and depth data, and prints received updates with statistics.

Java WebSocket 网关，连接股票和加密货币数据源，订阅交易和深度数据，打印实时更新和统计信息。

```bash
export INFOWAY_API_KEY="your_api_key"
mvn compile exec:java -Dexec.mainClass="io.infoway.examples.WebSocketGateway"
```

### 2. Market Data Service / 市场数据服务

**`java-examples/src/main/java/io/infoway/examples/MarketDataService.java`**

A REST market data service that fetches plate data, market temperature, breadth, leaders, trades, and klines using the Infoway Java SDK.

REST 市场数据服务，使用 Infoway Java SDK 获取板块数据、市场温度、涨跌比、领涨股、交易和 K 线数据。

```bash
export INFOWAY_API_KEY="your_api_key"
mvn compile exec:java -Dexec.mainClass="io.infoway.examples.MarketDataService"
```

---

## Project Structure / 项目结构

```
exchange-toolkit/
├── README.md
├── requirements.txt
├── .gitignore
├── examples/
│   ├── market_data_gateway/
│   │   └── gateway.py          # Multi-market WS gateway / 多市场WS网关
│   ├── plate_data_service/
│   │   └── service.py          # Plate data cache service / 板块数据缓存服务
│   ├── orderbook_aggregator/
│   │   └── aggregator.py       # Orderbook depth aggregator / 订单簿聚合器
│   └── kline_data_warehouse/
│       └── warehouse.py        # K-line SQLite warehouse / K线数据仓库
└── java-examples/
    ├── pom.xml
    └── src/main/java/io/infoway/examples/
        ├── WebSocketGateway.java   # Java WS gateway / Java WS网关
        └── MarketDataService.java  # Java REST service / Java REST服务
```

---

## API Key / API 密钥

All examples read the API key from the `INFOWAY_API_KEY` environment variable.

所有示例从 `INFOWAY_API_KEY` 环境变量读取 API 密钥。

```bash
export INFOWAY_API_KEY="your_api_key"
```

**Get your free API key at [infoway.io](https://infoway.io) -- 7-day free trial!**

**在 [infoway.io](https://infoway.io) 获取免费 API 密钥 -- 7 天免费试用！**

---

## License

MIT

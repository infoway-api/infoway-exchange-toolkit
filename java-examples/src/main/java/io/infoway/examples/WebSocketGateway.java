package io.infoway.examples;

import com.google.gson.JsonObject;
import io.infoway.sdk.InfowayWebSocket;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicLong;

/**
 * WebSocket Gateway Example
 * <p>
 * Reference implementation for exchange operators showing how to build a
 * real-time market data gateway using the Infoway Java WebSocket SDK.
 * <p>
 * Creates a WebSocket connection, subscribes to trade and depth data,
 * and prints received updates with basic statistics tracking.
 *
 * <p>Usage:</p>
 * <pre>
 * export INFOWAY_API_KEY="your_api_key"
 * mvn compile exec:java -Dexec.mainClass="io.infoway.examples.WebSocketGateway"
 * </pre>
 */
public class WebSocketGateway {

    private static final Logger log = LoggerFactory.getLogger(WebSocketGateway.class);

    private final InfowayWebSocket stockWs;
    private final InfowayWebSocket cryptoWs;
    private final AtomicLong tradeCount = new AtomicLong(0);
    private final AtomicLong depthCount = new AtomicLong(0);

    public WebSocketGateway(String apiKey) {
        // Stock WebSocket connection
        this.stockWs = InfowayWebSocket.builder()
                .apiKey(apiKey)
                .business("stock")
                .onTrade(this::handleTrade)
                .onDepth(this::handleDepth)
                .onReconnect(() -> log.info("[stock] Reconnected"))
                .onDisconnect(() -> log.warn("[stock] Disconnected"))
                .onError(e -> log.error("[stock] Error: {}", e.getMessage()))
                .build();

        // Crypto WebSocket connection
        this.cryptoWs = InfowayWebSocket.builder()
                .apiKey(apiKey)
                .business("crypto")
                .onTrade(this::handleTrade)
                .onDepth(this::handleDepth)
                .onReconnect(() -> log.info("[crypto] Reconnected"))
                .onDisconnect(() -> log.warn("[crypto] Disconnected"))
                .onError(e -> log.error("[crypto] Error: {}", e.getMessage()))
                .build();
    }

    /**
     * Start the gateway: connect to WebSocket feeds and subscribe to data.
     */
    public void start() {
        log.info("Starting WebSocket gateway...");

        // Connect both feeds
        stockWs.connect();
        cryptoWs.connect();

        // Subscribe to stock trades and depth
        stockWs.subscribeTrade("AAPL.US,TSLA.US,700.HK,9988.HK");
        stockWs.subscribeDepth("AAPL.US,TSLA.US");

        // Subscribe to crypto trades
        cryptoWs.subscribeTrade("BTCUSDT,ETHUSDT,SOLUSDT");

        log.info("Gateway started - subscribed to stock and crypto feeds");
    }

    /**
     * Stop the gateway and release resources.
     */
    public void stop() {
        log.info("Stopping gateway...");
        stockWs.close();
        cryptoWs.close();
        log.info("Gateway stopped. Trades received: {}, Depth updates: {}",
                tradeCount.get(), depthCount.get());
    }

    private void handleTrade(JsonObject msg) {
        long count = tradeCount.incrementAndGet();
        JsonObject data = msg.has("data") ? msg.getAsJsonObject("data") : msg;

        String code = data.has("code") ? data.get("code").getAsString() : "?";
        String price = data.has("price") ? data.get("price").getAsString() : "?";
        String volume = data.has("volume") ? data.get("volume").getAsString() : "?";

        log.info("TRADE #{} | {} | price={} | volume={}", count, code, price, volume);
    }

    private void handleDepth(JsonObject msg) {
        long count = depthCount.incrementAndGet();
        JsonObject data = msg.has("data") ? msg.getAsJsonObject("data") : msg;

        String code = data.has("code") ? data.get("code").getAsString() : "?";

        // Count bid/ask levels
        int bidLevels = 0;
        int askLevels = 0;
        if (data.has("bids") && data.get("bids").isJsonArray()) {
            bidLevels = data.getAsJsonArray("bids").size();
        }
        if (data.has("asks") && data.get("asks").isJsonArray()) {
            askLevels = data.getAsJsonArray("asks").size();
        }

        log.info("DEPTH #{} | {} | bids={} | asks={}", count, code, bidLevels, askLevels);
    }

    // -----------------------------------------------------------------------
    // Demo entrypoint
    // -----------------------------------------------------------------------

    public static void main(String[] args) throws InterruptedException {
        String apiKey = System.getenv("INFOWAY_API_KEY");
        if (apiKey == null || apiKey.isEmpty()) {
            apiKey = "YOUR_API_KEY";
        }

        WebSocketGateway gateway = new WebSocketGateway(apiKey);

        // Register shutdown hook for graceful cleanup
        CountDownLatch shutdownLatch = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            gateway.stop();
            shutdownLatch.countDown();
        }));

        // Start the gateway
        gateway.start();

        System.out.println("\nWebSocket gateway running. Press Ctrl+C to stop.\n");

        // Print stats every 60 seconds
        Thread statsThread = new Thread(() -> {
            while (!Thread.currentThread().isInterrupted()) {
                try {
                    Thread.sleep(60_000);
                    log.info("Stats: trades={}, depth_updates={}",
                            gateway.tradeCount.get(), gateway.depthCount.get());
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }, "stats-reporter");
        statsThread.setDaemon(true);
        statsThread.start();

        // Block until shutdown
        shutdownLatch.await();
    }
}

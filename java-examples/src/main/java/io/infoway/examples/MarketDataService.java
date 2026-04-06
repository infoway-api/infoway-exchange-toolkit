package io.infoway.examples;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonElement;
import io.infoway.sdk.InfowayClient;
import io.infoway.sdk.KlineType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * REST Market Data Service Example
 * <p>
 * Reference implementation for exchange operators showing how to use the
 * Infoway Java SDK to fetch plate (sector) data and market temperature
 * via the REST API.
 * <p>
 * Demonstrates:
 * <ul>
 *   <li>Fetching industry and concept plate data</li>
 *   <li>Querying market temperature / sentiment</li>
 *   <li>Getting market leaders and breadth data</li>
 *   <li>Fetching real-time trade and depth data</li>
 * </ul>
 *
 * <p>Usage:</p>
 * <pre>
 * export INFOWAY_API_KEY="your_api_key"
 * mvn compile exec:java -Dexec.mainClass="io.infoway.examples.MarketDataService"
 * </pre>
 */
public class MarketDataService {

    private static final Logger log = LoggerFactory.getLogger(MarketDataService.class);
    private static final Gson GSON = new GsonBuilder().setPrettyPrinting().create();

    private final InfowayClient client;

    public MarketDataService(String apiKey) {
        this.client = InfowayClient.builder()
                .apiKey(apiKey)
                .timeout(30)
                .build();
    }

    /**
     * Fetch and display market temperature / sentiment data.
     */
    public void showMarketTemperature() {
        log.info("Fetching market temperature...");
        try {
            JsonElement temp = client.market().getTemperature("US,HK,CN");
            System.out.println("\n=== Market Temperature ===");
            System.out.println(GSON.toJson(temp));
        } catch (Exception e) {
            log.error("Failed to fetch market temperature: {}", e.getMessage());
        }
    }

    /**
     * Fetch and display industry plate data for a market.
     */
    public void showIndustryPlates(String market) {
        log.info("Fetching industry plates for {}...", market);
        try {
            JsonElement plates = client.plate().getIndustry(market, 10);
            System.out.println("\n=== Industry Plates (" + market + ") ===");
            System.out.println(GSON.toJson(plates));
        } catch (Exception e) {
            log.error("Failed to fetch industry plates: {}", e.getMessage());
        }
    }

    /**
     * Fetch and display concept plate data for a market.
     */
    public void showConceptPlates(String market) {
        log.info("Fetching concept plates for {}...", market);
        try {
            JsonElement plates = client.plate().getConcept(market, 10);
            System.out.println("\n=== Concept Plates (" + market + ") ===");
            System.out.println(GSON.toJson(plates));
        } catch (Exception e) {
            log.error("Failed to fetch concept plates: {}", e.getMessage());
        }
    }

    /**
     * Fetch and display market breadth data.
     */
    public void showMarketBreadth(String market) {
        log.info("Fetching market breadth for {}...", market);
        try {
            JsonElement breadth = client.market().getBreadth(market);
            System.out.println("\n=== Market Breadth (" + market + ") ===");
            System.out.println(GSON.toJson(breadth));
        } catch (Exception e) {
            log.error("Failed to fetch market breadth: {}", e.getMessage());
        }
    }

    /**
     * Fetch and display market leaders.
     */
    public void showMarketLeaders(String market) {
        log.info("Fetching market leaders for {}...", market);
        try {
            JsonElement leaders = client.market().getLeaders(market, 5);
            System.out.println("\n=== Market Leaders (" + market + ") ===");
            System.out.println(GSON.toJson(leaders));
        } catch (Exception e) {
            log.error("Failed to fetch market leaders: {}", e.getMessage());
        }
    }

    /**
     * Fetch and display real-time trade data.
     */
    public void showTrades(String codes) {
        log.info("Fetching trades for {}...", codes);
        try {
            JsonElement trades = client.stock().getTrade(codes);
            System.out.println("\n=== Trades (" + codes + ") ===");
            System.out.println(GSON.toJson(trades));
        } catch (Exception e) {
            log.error("Failed to fetch trades: {}", e.getMessage());
        }
    }

    /**
     * Fetch and display daily kline data.
     */
    public void showKlines(String codes, int count) {
        log.info("Fetching daily klines for {} (count={})...", codes, count);
        try {
            JsonElement klines = client.stock().getKline(codes, KlineType.DAY, count);
            System.out.println("\n=== Daily K-lines (" + codes + ") ===");
            System.out.println(GSON.toJson(klines));
        } catch (Exception e) {
            log.error("Failed to fetch klines: {}", e.getMessage());
        }
    }

    /**
     * Release resources.
     */
    public void close() {
        client.close();
    }

    // -----------------------------------------------------------------------
    // Demo entrypoint
    // -----------------------------------------------------------------------

    public static void main(String[] args) {
        String apiKey = System.getenv("INFOWAY_API_KEY");
        if (apiKey == null || apiKey.isEmpty()) {
            apiKey = "YOUR_API_KEY";
        }

        MarketDataService service = new MarketDataService(apiKey);

        try {
            // Market overview
            service.showMarketTemperature();
            service.showMarketBreadth("US");
            service.showMarketLeaders("US");

            // Plate / sector data
            service.showIndustryPlates("US");
            service.showConceptPlates("HK");

            // Real-time market data
            service.showTrades("AAPL.US,TSLA.US");
            service.showKlines("AAPL.US", 10);

        } finally {
            service.close();
        }

        System.out.println("\nDone.");
    }
}

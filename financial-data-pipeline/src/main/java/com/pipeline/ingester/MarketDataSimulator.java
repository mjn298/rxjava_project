package com.pipeline.ingester;

import com.pipeline.models.MarketTick;
import io.reactivex.rxjava3.core.Observable;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;

/**
 * Simulates real-time market data using RxJava observables.
 * 
 * TODO: Module 1, Exercise 1.2 - Implement tick generation
 */
@Component
public class MarketDataSimulator {
    
    private final Random random = new Random();
    private final List<String> symbols = List.of("AAPL", "GOOGL", "MSFT", "TSLA", "AMZN");
    
    /**
     * Generate market ticks for a single symbol.
     * 
     * TODO: Module 1, Exercise 1.2 
     * - Create Observable that emits ticks every 100ms
     * - Use realistic price movements (random walk)
     * - Start with base price and apply small random changes
     */
    public Observable<MarketTick> generateTicks(String symbol) {
        // TODO: Implement this method
        // Hint: Use Observable.interval(100, TimeUnit.MILLISECONDS)
        //       .map(tick -> createMarketTick(symbol, currentPrice))
        
        return Observable.empty(); // Replace this
    }
    
    /**
     * Generate ticks for multiple symbols simultaneously.
     * 
     * TODO: Module 2 - Merge multiple symbol streams
     */
    public Observable<MarketTick> generateMultiSymbolTicks() {
        // TODO: Create observables for each symbol and merge them
        // Hint: Use Observable.merge()
        
        return Observable.empty(); // Replace this
    }
    
    /**
     * Generate high-frequency ticks for stress testing.
     * 
     * TODO: Module 2 - Handle backpressure
     */
    public Observable<MarketTick> generateHighFrequencyTicks(String symbol, int ticksPerSecond) {
        // TODO: Generate ticks at specified frequency
        // Consider backpressure handling
        
        return Observable.empty(); // Replace this
    }
    
    // Helper method for realistic price movements
    private BigDecimal simulatePriceMovement(BigDecimal currentPrice) {
        // 2% volatility with normal distribution
        double changePercent = random.nextGaussian() * 0.02;
        double multiplier = 1.0 + changePercent;
        return currentPrice.multiply(BigDecimal.valueOf(multiplier));
    }
    
    // Helper to get base price for symbol
    private BigDecimal getBasePrice(String symbol) {
        return switch (symbol) {
            case "AAPL" -> BigDecimal.valueOf(150.0);
            case "GOOGL" -> BigDecimal.valueOf(2800.0);
            case "MSFT" -> BigDecimal.valueOf(300.0);
            case "TSLA" -> BigDecimal.valueOf(200.0);
            case "AMZN" -> BigDecimal.valueOf(3200.0);
            default -> BigDecimal.valueOf(100.0);
        };
    }
}
package com.pipeline.models;

import lombok.*;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;

/**
 * Market statistics for analysis and monitoring.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@ToString
public class MarketStatistics {
    
    private String symbol;
    private Instant calculatedAt;
    private Duration period;
    
    // Price statistics
    private BigDecimal currentPrice;
    private BigDecimal openPrice;
    private BigDecimal highPrice;
    private BigDecimal lowPrice;
    private BigDecimal closePrice;
    private BigDecimal averagePrice;
    private BigDecimal vwap;
    
    // Volume statistics
    private Long totalVolume;
    private Long averageVolume;
    private Long tickCount;
    
    // Volatility metrics
    private BigDecimal standardDeviation;
    private BigDecimal volatility;
    private BigDecimal priceRange;
    
    // Performance metrics
    private BigDecimal dayChange;
    private BigDecimal dayChangePercent;
    private BigDecimal periodReturn;
    
    // Technical indicators
    private BigDecimal rsi;  // Relative Strength Index
    private BigDecimal macd;
    private BigDecimal bollingerUpper;
    private BigDecimal bollingerLower;
    
    /**
     * Check if price is near upper Bollinger band
     */
    public boolean isNearUpperBand() {
        if (currentPrice == null || bollingerUpper == null) {
            return false;
        }
        BigDecimal threshold = bollingerUpper.multiply(BigDecimal.valueOf(0.98));
        return currentPrice.compareTo(threshold) >= 0;
    }
    
    /**
     * Check if price is near lower Bollinger band
     */
    public boolean isNearLowerBand() {
        if (currentPrice == null || bollingerLower == null) {
            return false;
        }
        BigDecimal threshold = bollingerLower.multiply(BigDecimal.valueOf(1.02));
        return currentPrice.compareTo(threshold) <= 0;
    }
    
    /**
     * Check if RSI indicates oversold condition (< 30)
     */
    public boolean isOversold() {
        return rsi != null && rsi.compareTo(BigDecimal.valueOf(30)) < 0;
    }
    
    /**
     * Check if RSI indicates overbought condition (> 70)
     */
    public boolean isOverbought() {
        return rsi != null && rsi.compareTo(BigDecimal.valueOf(70)) > 0;
    }
}
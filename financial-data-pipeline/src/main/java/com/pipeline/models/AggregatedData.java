package com.pipeline.models;

import lombok.*;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;

/**
 * Represents aggregated market data over a time period.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class AggregatedData {
    
    private String symbol;
    private Instant startTime;
    private Instant endTime;
    
    private BigDecimal open;
    private BigDecimal high;
    private BigDecimal low;
    private BigDecimal close;
    
    private Long totalVolume;
    private Long tickCount;
    
    private BigDecimal vwap;  // Volume Weighted Average Price
    private BigDecimal averagePrice;
    
    @Builder.Default
    private Duration period = Duration.ofMinutes(1);
    
    /**
     * Calculate the price range (high - low)
     */
    public BigDecimal getPriceRange() {
        if (high == null || low == null) {
            return BigDecimal.ZERO;
        }
        return high.subtract(low);
    }
    
    /**
     * Check if this was a bullish period (close > open)
     */
    public boolean isBullish() {
        if (close == null || open == null) {
            return false;
        }
        return close.compareTo(open) > 0;
    }
    
    /**
     * Get the average volume per tick
     */
    public double getAverageVolumePerTick() {
        if (tickCount == null || tickCount == 0) {
            return 0.0;
        }
        return totalVolume.doubleValue() / tickCount;
    }
}
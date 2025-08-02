package com.pipeline.models;

import com.fasterxml.jackson.annotation.JsonFormat;
import lombok.*;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.util.UUID;

/**
 * Represents a single market data tick.
 * Uses Lombok to reduce boilerplate code.
 * 
 * Required fields are enforced using @NonNull which throws
 * NullPointerException if null values are passed.
 */
@Data
@Builder(toBuilder = true)
@NoArgsConstructor
@AllArgsConstructor
@EqualsAndHashCode(of = "id")
public class MarketTick {
    
    @Builder.Default
    private UUID id = UUID.randomUUID();
    
    @NonNull  // Lombok's null check - throws NullPointerException if null
    private String symbol;
    
    @NonNull
    private BigDecimal price;  // NEVER use double for financial data!
    
    @NonNull
    private Long volume;
    
    @JsonFormat(shape = JsonFormat.Shape.STRING, pattern = "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'")
    @Builder.Default
    private Instant timestamp = Instant.now();
    
    @NonNull
    private String exchange;
    
    /**
     * Factory method with validation for creating MarketTick instances
     */
    public static MarketTick create(String symbol, BigDecimal price, Long volume, String exchange) {
        // Null checks
        if (symbol == null) throw new IllegalArgumentException("Symbol cannot be null");
        if (price == null) throw new IllegalArgumentException("Price cannot be null");
        if (volume == null) throw new IllegalArgumentException("Volume cannot be null");
        if (exchange == null) throw new IllegalArgumentException("Exchange cannot be null");
        
        // Business validation
        if (symbol.trim().isEmpty()) {
            throw new IllegalArgumentException("Symbol cannot be empty");
        }
        if (price.compareTo(BigDecimal.ZERO) <= 0) {
            throw new IllegalArgumentException("Price must be positive, got: " + price);
        }
        if (volume <= 0) {
            throw new IllegalArgumentException("Volume must be positive, got: " + volume);
        }
        
        // Create with normalized values
        return MarketTick.builder()
                .symbol(symbol.toUpperCase().trim())
                .price(price)
                .volume(volume)
                .exchange(exchange.toUpperCase().trim())
                .build();
    }
    
    /**
     * Convenience factory method for common use case
     */
    public static MarketTick of(String symbol, double price, long volume, String exchange) {
        return create(symbol, BigDecimal.valueOf(price), volume, exchange);
    }
    
    /**
     * Validate this tick's data
     */
    public void validate() {
        if (symbol.trim().isEmpty()) {
            throw new IllegalStateException("Symbol cannot be empty");
        }
        if (price.compareTo(BigDecimal.ZERO) <= 0) {
            throw new IllegalStateException("Price must be positive");
        }
        if (volume <= 0) {
            throw new IllegalStateException("Volume must be positive");
        }
        if (timestamp.isAfter(Instant.now().plusSeconds(60))) {
            throw new IllegalStateException("Timestamp cannot be more than 60 seconds in the future");
        }
    }
    
    /**
     * Check if this tick represents an expensive stock (> $100)
     */
    public boolean isExpensive() {
        return price != null && price.compareTo(BigDecimal.valueOf(100)) > 0;
    }
    
    /**
     * Check if this tick has high volume (> 10,000)
     */
    public boolean isHighVolume() {
        return volume != null && volume > 10000;
    }
    
    /**
     * Calculate price change from another tick
     */
    public BigDecimal getPriceChange(MarketTick other) {
        if (other == null || other.getPrice() == null || this.price == null) {
            return BigDecimal.ZERO;
        }
        return this.price.subtract(other.getPrice());
    }
    
    /**
     * Calculate percentage change from another tick
     */
    public BigDecimal getPercentageChange(MarketTick other) {
        if (other == null || other.getPrice() == null || 
            other.getPrice().compareTo(BigDecimal.ZERO) == 0 || this.price == null) {
            return BigDecimal.ZERO;
        }
        
        BigDecimal change = getPriceChange(other);
        return change.divide(other.getPrice(), 4, RoundingMode.HALF_UP)
                     .multiply(BigDecimal.valueOf(100));
    }
    
    @Override
    public String toString() {
        return String.format("MarketTick{symbol='%s', price=%s, volume=%d, timestamp=%s, exchange='%s'}", 
                symbol, price, volume, timestamp, exchange);
    }
}
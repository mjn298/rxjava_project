package com.pipeline.models.examples;

import lombok.*;

import javax.validation.constraints.NotBlank;
import javax.validation.constraints.NotNull;
import javax.validation.constraints.Positive;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * Examples of different approaches to null safety with Lombok builders.
 */
public class NullSafetyExamples {

    /**
     * Approach 1: Using Lombok's @NonNull
     * - Throws NullPointerException at runtime if null is passed
     * - Works with setters and constructor parameters
     */
    @Data
    @Builder
    @AllArgsConstructor
    public static class MarketDataWithNonNull {
        @NonNull
        private String symbol;
        
        @NonNull
        private BigDecimal price;
        
        @NonNull
        @Builder.Default
        private Instant timestamp = Instant.now();
    }

    /**
     * Approach 2: Custom builder with validation
     * - Provides compile-time safety
     * - Can add custom validation logic
     */
    @Value
    @Builder(builderClassName = "Builder", buildMethodName = "internalBuild")
    public static class MarketDataWithCustomBuilder {
        String symbol;
        BigDecimal price;
        Long volume;
        
        public static class Builder {
            public MarketDataWithCustomBuilder build() {
                // Validate required fields
                Objects.requireNonNull(symbol, "Symbol cannot be null");
                Objects.requireNonNull(price, "Price cannot be null");
                Objects.requireNonNull(volume, "Volume cannot be null");
                
                // Additional validation
                if (price.compareTo(BigDecimal.ZERO) <= 0) {
                    throw new IllegalArgumentException("Price must be positive");
                }
                if (volume <= 0) {
                    throw new IllegalArgumentException("Volume must be positive");
                }
                
                return internalBuild();
            }
        }
    }

    /**
     * Approach 3: Using JSR-303 Bean Validation
     * - Declarative validation
     * - Works with Spring's @Valid annotation
     */
    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class MarketDataWithBeanValidation {
        @NotNull(message = "Symbol is required")
        @NotBlank(message = "Symbol cannot be blank")
        private String symbol;
        
        @NotNull(message = "Price is required")
        @Positive(message = "Price must be positive")
        private BigDecimal price;
        
        @NotNull(message = "Volume is required")
        @Positive(message = "Volume must be positive")
        private Long volume;
        
        @NotNull
        @Builder.Default
        private UUID id = UUID.randomUUID();
    }

    /**
     * Approach 4: Factory method pattern
     * - Full control over object creation
     * - Can enforce invariants
     */
    @Value
    @Builder(access = AccessLevel.PRIVATE)
    public static class MarketDataWithFactory {
        String symbol;
        BigDecimal price;
        Long volume;
        Instant timestamp;
        
        public static MarketDataWithFactory create(String symbol, BigDecimal price, Long volume) {
            // Null checks
            Objects.requireNonNull(symbol, "Symbol cannot be null");
            Objects.requireNonNull(price, "Price cannot be null");
            Objects.requireNonNull(volume, "Volume cannot be null");
            
            // Business rule validation
            if (symbol.trim().isEmpty()) {
                throw new IllegalArgumentException("Symbol cannot be empty");
            }
            if (price.compareTo(BigDecimal.ZERO) <= 0) {
                throw new IllegalArgumentException("Price must be positive");
            }
            if (volume <= 0) {
                throw new IllegalArgumentException("Volume must be positive");
            }
            
            return MarketDataWithFactory.builder()
                    .symbol(symbol.toUpperCase())
                    .price(price)
                    .volume(volume)
                    .timestamp(Instant.now())
                    .build();
        }
    }

    /**
     * Approach 5: Step Builder Pattern
     * - Enforces required fields at compile time
     * - Guides users through object creation
     */
    public static class MarketDataStepBuilder {
        private MarketDataStepBuilder() {}
        
        public static SymbolStep builder() {
            return new Builder();
        }
        
        public interface SymbolStep {
            PriceStep symbol(String symbol);
        }
        
        public interface PriceStep {
            VolumeStep price(BigDecimal price);
        }
        
        public interface VolumeStep {
            BuildStep volume(Long volume);
        }
        
        public interface BuildStep {
            BuildStep exchange(String exchange);
            MarketData build();
        }
        
        @Value
        public static class MarketData {
            String symbol;
            BigDecimal price;
            Long volume;
            String exchange;
            Instant timestamp;
        }
        
        private static class Builder implements SymbolStep, PriceStep, VolumeStep, BuildStep {
            private String symbol;
            private BigDecimal price;
            private Long volume;
            private String exchange = "UNKNOWN";
            
            @Override
            public PriceStep symbol(String symbol) {
                this.symbol = Objects.requireNonNull(symbol, "Symbol cannot be null");
                return this;
            }
            
            @Override
            public VolumeStep price(BigDecimal price) {
                this.price = Objects.requireNonNull(price, "Price cannot be null");
                if (price.compareTo(BigDecimal.ZERO) <= 0) {
                    throw new IllegalArgumentException("Price must be positive");
                }
                return this;
            }
            
            @Override
            public BuildStep volume(Long volume) {
                this.volume = Objects.requireNonNull(volume, "Volume cannot be null");
                if (volume <= 0) {
                    throw new IllegalArgumentException("Volume must be positive");
                }
                return this;
            }
            
            @Override
            public BuildStep exchange(String exchange) {
                this.exchange = Objects.requireNonNull(exchange, "Exchange cannot be null");
                return this;
            }
            
            @Override
            public MarketData build() {
                return new MarketData(symbol, price, volume, exchange, Instant.now());
            }
        }
    }

    /**
     * Usage examples
     */
    public static void main(String[] args) {
        // Example 1: Lombok @NonNull - throws NPE at runtime
        try {
            MarketDataWithNonNull data1 = MarketDataWithNonNull.builder()
                    .symbol("AAPL")
                    .price(null)  // This will throw NullPointerException
                    .build();
        } catch (NullPointerException e) {
            System.out.println("Expected NPE: " + e.getMessage());
        }

        // Example 2: Custom builder validation
        try {
            MarketDataWithCustomBuilder data2 = MarketDataWithCustomBuilder.builder()
                    .symbol("AAPL")
                    .price(BigDecimal.valueOf(-10))  // This will throw IllegalArgumentException
                    .volume(1000L)
                    .build();
        } catch (IllegalArgumentException e) {
            System.out.println("Expected validation error: " + e.getMessage());
        }

        // Example 3: Factory method
        MarketDataWithFactory data3 = MarketDataWithFactory.create(
                "AAPL",
                BigDecimal.valueOf(150.50),
                1000000L
        );
        System.out.println("Created with factory: " + data3);

        // Example 4: Step builder - compile-time safety
        MarketDataStepBuilder.MarketData data4 = MarketDataStepBuilder.builder()
                .symbol("AAPL")           // Required
                .price(BigDecimal.valueOf(150.50))  // Required
                .volume(1000000L)          // Required
                .exchange("NASDAQ")        // Optional
                .build();
        System.out.println("Created with step builder: " + data4);
        
        // This won't compile - enforces order and required fields:
        // MarketDataStepBuilder.MarketData data5 = MarketDataStepBuilder.builder()
        //         .price(BigDecimal.valueOf(150.50))  // Can't skip symbol!
        //         .build();
    }
}
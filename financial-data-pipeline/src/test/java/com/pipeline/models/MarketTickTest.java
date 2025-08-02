package com.pipeline.models;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;

import java.math.BigDecimal;

import static org.junit.jupiter.api.Assertions.*;

class MarketTickTest {

    @Test
    @DisplayName("Builder with @NonNull should throw NPE for null values")
    void testBuilderNullSafety() {
        // Symbol is null - should throw NPE
        assertThrows(NullPointerException.class, () -> {
            MarketTick.builder()
                    .symbol(null)
                    .price(BigDecimal.valueOf(100))
                    .volume(1000L)
                    .exchange("NYSE")
                    .build();
        });

        // Price is null - should throw NPE
        assertThrows(NullPointerException.class, () -> {
            MarketTick.builder()
                    .symbol("AAPL")
                    .price(null)
                    .volume(1000L)
                    .exchange("NYSE")
                    .build();
        });

        // Volume is null - should throw NPE
        assertThrows(NullPointerException.class, () -> {
            MarketTick.builder()
                    .symbol("AAPL")
                    .price(BigDecimal.valueOf(100))
                    .volume(null)
                    .exchange("NYSE")
                    .build();
        });
    }

    @Test
    @DisplayName("Factory method should validate business rules")
    void testFactoryMethodValidation() {
        // Null symbol - should throw IllegalArgumentException
        Exception nullSymbol = assertThrows(IllegalArgumentException.class, () -> {
            MarketTick.create(null, BigDecimal.valueOf(100), 1000L, "NYSE");
        });
        assertEquals("Symbol cannot be null", nullSymbol.getMessage());

        // Empty symbol - should throw IllegalArgumentException
        Exception emptySymbol = assertThrows(IllegalArgumentException.class, () -> {
            MarketTick.create("  ", BigDecimal.valueOf(100), 1000L, "NYSE");
        });
        assertEquals("Symbol cannot be empty", emptySymbol.getMessage());

        // Negative price - should throw IllegalArgumentException
        Exception negativePrice = assertThrows(IllegalArgumentException.class, () -> {
            MarketTick.create("AAPL", BigDecimal.valueOf(-10), 1000L, "NYSE");
        });
        assertTrue(negativePrice.getMessage().contains("Price must be positive"));

        // Zero price - should throw IllegalArgumentException
        Exception zeroPrice = assertThrows(IllegalArgumentException.class, () -> {
            MarketTick.create("AAPL", BigDecimal.ZERO, 1000L, "NYSE");
        });
        assertTrue(zeroPrice.getMessage().contains("Price must be positive"));

        // Negative volume - should throw IllegalArgumentException
        Exception negativeVolume = assertThrows(IllegalArgumentException.class, () -> {
            MarketTick.create("AAPL", BigDecimal.valueOf(100), -1000L, "NYSE");
        });
        assertTrue(negativeVolume.getMessage().contains("Volume must be positive"));
    }

    @Test
    @DisplayName("Factory method should normalize values")
    void testFactoryMethodNormalization() {
        // Create with lowercase symbol and exchange
        MarketTick tick = MarketTick.create("aapl", BigDecimal.valueOf(150.50), 1000000L, "nasdaq");
        
        // Should be normalized to uppercase
        assertEquals("AAPL", tick.getSymbol());
        assertEquals("NASDAQ", tick.getExchange());
        assertEquals(BigDecimal.valueOf(150.50), tick.getPrice());
        assertEquals(1000000L, tick.getVolume());
        assertNotNull(tick.getId());
        assertNotNull(tick.getTimestamp());
    }

    @Test
    @DisplayName("Convenience factory method should work")
    void testConvenienceFactoryMethod() {
        MarketTick tick = MarketTick.of("GOOGL", 2800.75, 500000, "NYSE");
        
        assertEquals("GOOGL", tick.getSymbol());
        assertEquals(BigDecimal.valueOf(2800.75), tick.getPrice());
        assertEquals(500000L, tick.getVolume());
        assertEquals("NYSE", tick.getExchange());
    }

    @Test
    @DisplayName("Validate method should check business rules")
    void testValidateMethod() {
        // Create a valid tick
        MarketTick validTick = MarketTick.create("AAPL", BigDecimal.valueOf(150), 1000L, "NYSE");
        
        // Should not throw
        assertDoesNotThrow(() -> validTick.validate());
        
        // Create tick with builder (bypassing factory validation)
        MarketTick invalidTick = MarketTick.builder()
                .symbol("AAPL")
                .price(BigDecimal.valueOf(-10))  // Invalid!
                .volume(1000L)
                .exchange("NYSE")
                .build();
        
        // Validate should catch the invalid price
        assertThrows(IllegalStateException.class, () -> invalidTick.validate());
    }

    @Test
    @DisplayName("Business methods should work correctly")
    void testBusinessMethods() {
        MarketTick expensiveTick = MarketTick.create("AAPL", BigDecimal.valueOf(150), 1000L, "NYSE");
        MarketTick cheapTick = MarketTick.create("XYZ", BigDecimal.valueOf(50), 1000L, "NYSE");
        MarketTick highVolumeTick = MarketTick.create("MSFT", BigDecimal.valueOf(300), 50000L, "NASDAQ");
        MarketTick lowVolumeTick = MarketTick.create("ABC", BigDecimal.valueOf(10), 100L, "OTC");
        
        // Test isExpensive
        assertTrue(expensiveTick.isExpensive());
        assertFalse(cheapTick.isExpensive());
        
        // Test isHighVolume
        assertTrue(highVolumeTick.isHighVolume());
        assertFalse(lowVolumeTick.isHighVolume());
        
        // Test price change calculation
        BigDecimal priceChange = expensiveTick.getPriceChange(cheapTick);
        assertEquals(BigDecimal.valueOf(100), priceChange);
        
        // Test percentage change
        BigDecimal percentChange = expensiveTick.getPercentageChange(cheapTick);
        assertEquals(0, BigDecimal.valueOf(200.0).compareTo(percentChange));
    }

    @Test
    @DisplayName("Builder pattern still works for valid data")
    void testBuilderWithValidData() {
        // Standard builder usage should still work
        MarketTick tick = MarketTick.builder()
                .symbol("AAPL")
                .price(BigDecimal.valueOf(150.50))
                .volume(1000000L)
                .exchange("NASDAQ")
                .build();
        
        assertEquals("AAPL", tick.getSymbol());
        assertEquals(BigDecimal.valueOf(150.50), tick.getPrice());
        assertEquals(1000000L, tick.getVolume());
        assertEquals("NASDAQ", tick.getExchange());
        assertNotNull(tick.getId());
        assertNotNull(tick.getTimestamp());
    }

    @Test
    @DisplayName("ToBuilder should create a copy")
    void testToBuilder() {
        MarketTick original = MarketTick.create("AAPL", BigDecimal.valueOf(150), 1000L, "NYSE");
        
        // Create a modified copy
        MarketTick updated = original.toBuilder()
                .price(BigDecimal.valueOf(155))
                .volume(2000L)
                .build();
        
        // Original should be unchanged
        assertEquals(BigDecimal.valueOf(150), original.getPrice());
        assertEquals(1000L, original.getVolume());
        
        // Updated should have new values
        assertEquals("AAPL", updated.getSymbol());  // Same symbol
        assertEquals(BigDecimal.valueOf(155), updated.getPrice());  // New price
        assertEquals(2000L, updated.getVolume());  // New volume
        assertEquals("NYSE", updated.getExchange());  // Same exchange
    }
}
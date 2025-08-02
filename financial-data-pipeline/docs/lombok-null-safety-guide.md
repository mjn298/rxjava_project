# Lombok Null Safety Guide

## Overview

This guide explains different approaches to ensure null safety when using Lombok's builder pattern in the Financial Data Pipeline project.

## Approaches to Null Safety

### 1. Lombok's @NonNull Annotation

The simplest approach using Lombok's built-in null checking:

```java
@Data
@Builder
public class MarketData {
    @NonNull
    private String symbol;
    
    @NonNull
    private BigDecimal price;
}
```

**Pros:**
- Simple and declarative
- Works with setters, constructors, and builder
- Generates null checks automatically

**Cons:**
- Runtime checking only (throws NullPointerException)
- No compile-time safety
- Limited validation beyond null checks

### 2. Custom Builder Validation

Extend the builder with custom validation logic:

```java
@Data
@Builder(builderClassName = "MarketTickBuilder")
public class MarketTick {
    @NonNull
    private String symbol;
    private BigDecimal price;
    
    public static class MarketTickBuilder {
        public MarketTick build() {
            // Custom validation
            if (price != null && price.compareTo(BigDecimal.ZERO) <= 0) {
                throw new IllegalArgumentException("Price must be positive");
            }
            
            // Normalize data
            if (symbol != null) {
                symbol = symbol.toUpperCase().trim();
            }
            
            return new MarketTick(symbol, price);
        }
    }
}
```

**Pros:**
- Full control over validation
- Can add business rules
- Can normalize/transform data

**Cons:**
- More code to write
- Still runtime validation

### 3. JSR-303 Bean Validation

Use standard validation annotations:

```java
@Data
@Builder
@Validated
public class MarketData {
    @NotNull(message = "Symbol is required")
    @NotBlank(message = "Symbol cannot be blank")
    @Pattern(regexp = "[A-Z]+", message = "Symbol must be uppercase")
    private String symbol;
    
    @NotNull(message = "Price is required")
    @Positive(message = "Price must be positive")
    @DecimalMax(value = "999999.99", message = "Price too high")
    private BigDecimal price;
}
```

**Usage with Spring:**
```java
@RestController
public class MarketDataController {
    @PostMapping("/market-data")
    public ResponseEntity<MarketData> create(@Valid @RequestBody MarketData data) {
        // Validation happens automatically
        return ResponseEntity.ok(data);
    }
}
```

**Pros:**
- Declarative validation
- Integrates with Spring
- Rich set of constraints
- Custom error messages

**Cons:**
- Requires validation framework
- Manual validation needed outside Spring context

### 4. Factory Method Pattern

Hide builder and provide factory methods:

```java
@Value
@Builder(access = AccessLevel.PRIVATE)
public class MarketData {
    String symbol;
    BigDecimal price;
    Long volume;
    
    public static MarketData create(String symbol, BigDecimal price, Long volume) {
        // Validation
        Objects.requireNonNull(symbol, "Symbol cannot be null");
        Objects.requireNonNull(price, "Price cannot be null");
        
        if (price.compareTo(BigDecimal.ZERO) <= 0) {
            throw new IllegalArgumentException("Price must be positive");
        }
        
        return MarketData.builder()
                .symbol(symbol.toUpperCase())
                .price(price)
                .volume(volume)
                .build();
    }
}
```

**Pros:**
- Clear API
- Enforces validation
- Can have multiple factory methods

**Cons:**
- No fluent builder API
- More verbose for many fields

### 5. Step Builder Pattern

Enforce required fields at compile time:

```java
public class MarketDataBuilder {
    public static SymbolStep builder() {
        return new Builder();
    }
    
    public interface SymbolStep {
        PriceStep symbol(String symbol);
    }
    
    public interface PriceStep {
        BuildStep price(BigDecimal price);
    }
    
    public interface BuildStep {
        BuildStep volume(Long volume);  // Optional
        MarketData build();
    }
    
    // Usage - won't compile without required fields:
    MarketData data = MarketDataBuilder.builder()
            .symbol("AAPL")      // Required
            .price(BigDecimal.valueOf(150))  // Required
            .volume(1000L)       // Optional
            .build();
}
```

**Pros:**
- Compile-time safety
- Guides users through creation
- Clear required vs optional fields

**Cons:**
- Complex to implement
- Less flexible than standard builder

## Recommended Approach for This Project

For the Financial Data Pipeline project, we recommend a combination:

1. **Use @NonNull for required fields** - Simple and effective for basic null checking
2. **Add custom builder validation** - For business rules like positive prices
3. **Use Bean Validation for REST APIs** - Automatic validation in Spring controllers
4. **Consider factory methods for complex objects** - When creation logic is complex

### Example Implementation

```java
@Data
@Builder(toBuilder = true)
@NoArgsConstructor
@AllArgsConstructor
public class MarketTick {
    
    @NonNull
    private String symbol;
    
    @NonNull
    @Positive  // Bean validation for REST endpoints
    private BigDecimal price;
    
    @NonNull
    @Positive
    private Long volume;
    
    @Builder.Default
    private Instant timestamp = Instant.now();
    
    // Factory method for common use case
    public static MarketTick of(String symbol, double price, long volume) {
        return MarketTick.builder()
                .symbol(symbol)
                .price(BigDecimal.valueOf(price))
                .volume(volume)
                .build();
    }
    
    // Validation method for complex checks
    public void validate() {
        if (timestamp.isAfter(Instant.now())) {
            throw new IllegalStateException("Timestamp cannot be in the future");
        }
    }
}
```

## Best Practices

1. **Always use @NonNull for required fields** - Fail fast on null values
2. **Validate early** - Check values as soon as possible
3. **Provide clear error messages** - Help developers understand what went wrong
4. **Document requirements** - Use JavaDoc to explain constraints
5. **Consider immutability** - Use @Value for immutable objects
6. **Test edge cases** - Write tests for null values and invalid inputs

## Testing Null Safety

```java
@Test
public void testNullSafety() {
    // Should throw NullPointerException
    assertThrows(NullPointerException.class, () -> {
        MarketTick.builder()
                .symbol(null)
                .price(BigDecimal.TEN)
                .volume(100L)
                .build();
    });
    
    // Should throw IllegalArgumentException
    assertThrows(IllegalArgumentException.class, () -> {
        MarketTick.builder()
                .symbol("AAPL")
                .price(BigDecimal.valueOf(-10))
                .volume(100L)
                .build();
    });
    
    // Should succeed
    MarketTick tick = MarketTick.builder()
            .symbol("AAPL")
            .price(BigDecimal.valueOf(150))
            .volume(1000L)
            .exchange("NASDAQ")
            .build();
            
    assertNotNull(tick);
    assertEquals("AAPL", tick.getSymbol());
}
```

## Integration with RxJava

When using these models with RxJava, consider:

```java
public Observable<MarketTick> validateAndProcess(Observable<MarketTick> ticks) {
    return ticks
        .filter(Objects::nonNull)  // Filter null objects
        .map(tick -> {
            // Validate each tick
            tick.validate();
            return tick;
        })
        .onErrorResumeNext(error -> {
            log.error("Invalid tick", error);
            return Observable.empty();
        });
}
```

## Summary

- Use **@NonNull** for simple null checking
- Add **custom validation** in builders for business rules
- Use **Bean Validation** for REST endpoints
- Consider **factory methods** for complex creation logic
- Always **document** and **test** your constraints
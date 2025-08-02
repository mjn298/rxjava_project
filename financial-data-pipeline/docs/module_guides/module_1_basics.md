# Module 1: RxJava Basics

## Overview
This module introduces the fundamental concepts of reactive programming with RxJava 3. You'll learn how to create observables, work with subscribers, and handle financial market data streams.

## Learning Objectives
- Understand Observable and Observer patterns
- Create and subscribe to data streams
- Transform data using basic operators
- Handle errors in reactive streams
- Apply reactive patterns to financial data

## Duration: 2-3 hours

## Prerequisites
- Java 24 installed
- Basic understanding of Java streams and lambdas
- Familiarity with financial market concepts (helpful but not required)
- Understanding of Lombok annotations (we use @Data, @Builder, etc.)

## Key Concepts

### 1. Observable Pattern
RxJava implements the Observer pattern with these core types:
- **Observable**: Emits items over time
- **Observer**: Receives and processes emitted items
- **Subscription**: Connection between Observable and Observer
- **Disposable**: Allows canceling subscriptions

### 2. Data Flow
```
[Data Source] -> Observable -> Operators -> Observer -> [Side Effects]
```

### 3. Financial Context
In trading systems, observables represent:
- Market data feeds (price ticks)
- Order flow
- Risk metrics
- Technical indicators

## Hands-On Exercises

### Exercise 1.1: Complete the MarketTick Model

**Location**: `src/main/java/com/pipeline/models/MarketTick.java`

**Task**: Implement a complete financial market tick model

```java
public class MarketTick {
    private UUID id;
    private String symbol;
    private BigDecimal price;  // NEVER use double for money!
    private Long volume;
    private Instant timestamp;
    private String exchange;
    
    // TODO: Add getters and setters
    public String getSymbol() { return symbol; }
    public void setSymbol(String symbol) { this.symbol = symbol; }
    
    public BigDecimal getPrice() { return price; }
    public void setPrice(BigDecimal price) { this.price = price; }
    
    public Long getVolume() { return volume; }
    public void setVolume(Long volume) { this.volume = volume; }
    
    public Instant getTimestamp() { return timestamp; }
    public void setTimestamp(Instant timestamp) { this.timestamp = timestamp; }
    
    public String getExchange() { return exchange; }
    public void setExchange(String exchange) { this.exchange = exchange; }
    
    // TODO: Implement business logic
    public boolean isExpensive() {
        return price.compareTo(BigDecimal.valueOf(100)) > 0;
    }
    
    public boolean isHighVolume() {
        return volume > 10000;
    }
}
```

**Key Points**:
- Always use `BigDecimal` for monetary values
- Include timestamp for time-series analysis
- Add business methods for domain logic

### Exercise 1.2: Create Your First Observable

**Location**: `src/main/java/com/pipeline/ingester/MarketDataSimulator.java`

**Task**: Generate simulated market data stream

```java
public Observable<MarketTick> generateTicks(String symbol) {
    BigDecimal basePrice = getBasePrice(symbol);
    AtomicReference<BigDecimal> currentPrice = new AtomicReference<>(basePrice);
    
    return Observable.interval(100, TimeUnit.MILLISECONDS)
        .map(tickNumber -> {
            // Simulate realistic price movement
            BigDecimal newPrice = simulatePriceMovement(currentPrice.get());
            currentPrice.set(newPrice);
            
            // Create market tick
            MarketTick tick = new MarketTick(
                symbol,
                newPrice,
                random.nextLong(1000, 10000),
                "NYSE"
            );
            
            return tick;
        })
        .doOnNext(tick -> log.debug("Generated tick: {}", tick))
        .doOnError(error -> log.error("Error generating tick", error));
}
```

**Key Patterns**:
- `Observable.interval()` for time-based emissions
- `map()` for data transformation
- `doOnNext()` for side effects (logging)
- `doOnError()` for error handling

### Exercise 1.3: Subscribe and Process

**Task**: Create subscribers with different processing logic

```java
public void processMarketData() {
    Observable<MarketTick> tickStream = generateTicks("AAPL");
    
    // Subscriber 1: Log all ticks
    Disposable logSubscription = tickStream
        .subscribe(
            tick -> log.info("Tick: {}", tick),
            error -> log.error("Stream error", error),
            () -> log.info("Stream completed")
        );
    
    // Subscriber 2: Filter and alert on expensive stocks
    Disposable alertSubscription = tickStream
        .filter(tick -> tick.isExpensive())
        .subscribe(tick -> alertOnHighPrice(tick));
    
    // Subscriber 3: Calculate statistics
    Disposable statsSubscription = tickStream
        .scan(new TickStatistics(), (stats, tick) -> {
            stats.addTick(tick);
            return stats;
        })
        .sample(1, TimeUnit.SECONDS)
        .subscribe(stats -> log.info("Stats: {}", stats));
    
    // Clean up after 10 seconds
    Observable.timer(10, TimeUnit.SECONDS)
        .subscribe(x -> {
            logSubscription.dispose();
            alertSubscription.dispose();
            statsSubscription.dispose();
        });
}
```

### Exercise 1.4: Error Handling

**Task**: Implement robust error handling

```java
public Observable<MarketTick> resilientTickStream(String symbol) {
    return generateTicks(symbol)
        .map(tick -> {
            // Simulate occasional errors
            if (random.nextDouble() < 0.1) {
                throw new RuntimeException("Simulated market data error");
            }
            return tick;
        })
        .retry(3)  // Retry up to 3 times
        .onErrorResumeNext(error -> {
            log.error("Failed after retries, using fallback", error);
            return Observable.just(createFallbackTick(symbol));
        })
        .doOnError(error -> alertOpsTeam(error));
}
```

## Common Patterns

### 1. Hot vs Cold Observables

```java
// Cold Observable - new sequence for each subscriber
Observable<Long> cold = Observable.interval(1, TimeUnit.SECONDS);

// Hot Observable - shared sequence
ConnectableObservable<Long> hot = Observable
    .interval(1, TimeUnit.SECONDS)
    .publish();
    
hot.connect(); // Start emitting

// Subscribers receive same values
hot.subscribe(val -> log.info("Sub1: {}", val));
hot.subscribe(val -> log.info("Sub2: {}", val));
```

### 2. Lifecycle Management

```java
public class MarketDataService {
    private final CompositeDisposable disposables = new CompositeDisposable();
    
    public void start() {
        Disposable subscription = marketDataFeed
            .subscribe(this::processTick);
        disposables.add(subscription);
    }
    
    public void stop() {
        disposables.clear(); // Dispose all subscriptions
    }
}
```

### 3. Testing Observables

```java
@Test
public void testTickGeneration() {
    TestObserver<MarketTick> testObserver = new TestObserver<>();
    
    generateTicks("AAPL")
        .take(5)
        .subscribe(testObserver);
    
    testObserver.awaitCount(5);
    testObserver.assertValueCount(5);
    testObserver.assertNoErrors();
    
    List<MarketTick> ticks = testObserver.values();
    assertTrue(ticks.stream().allMatch(t -> t.getSymbol().equals("AAPL")));
}
```

## Best Practices

1. **Always Dispose Subscriptions**
   ```java
   @Component
   public class TradingService implements DisposableBean {
       private final CompositeDisposable disposables = new CompositeDisposable();
       
       @Override
       public void destroy() {
           disposables.dispose();
       }
   }
   ```

2. **Use Appropriate Operators**
   - `filter()` for conditional processing
   - `map()` for transformation
   - `flatMap()` for async operations
   - `scan()` for accumulation

3. **Handle Errors Gracefully**
   - Use `retry()` for transient failures
   - Use `onErrorResumeNext()` for fallbacks
   - Log errors for monitoring

4. **Consider Memory Usage**
   - Avoid unbounded buffers
   - Use `sample()` or `throttle()` for high-frequency streams
   - Dispose unused subscriptions

## Troubleshooting

### Common Issues

1. **No emissions received**
   - Check if Observable is cold (needs subscription)
   - Verify subscription is not immediately disposed
   - Ensure no early filtering

2. **Memory leaks**
   - Always dispose subscriptions
   - Avoid storing all emitted values
   - Use `take()` or `takeUntil()` for finite streams

3. **Thread issues**
   - Observables are single-threaded by default
   - Use schedulers for concurrent processing (Module 2)

## Assignment

Build a complete market data monitoring system that:
1. Generates ticks for 5 different symbols
2. Filters ticks based on price thresholds
3. Calculates moving average for each symbol
4. Alerts when price deviates significantly from average
5. Handles errors gracefully
6. Properly manages subscription lifecycle

## Additional Resources

- [RxJava Documentation](http://reactivex.io/documentation/observable.html)
- [Marble Diagrams](https://rxmarbles.com/)
- [RxJava Operator Decision Tree](http://reactivex.io/documentation/operators.html)

## Next Module Preview

In Module 2, you'll learn:
- Handling backpressure in high-volume streams
- Using schedulers for concurrency
- Merging and combining multiple streams
- Performance optimization techniques
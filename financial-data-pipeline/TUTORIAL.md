# Financial Data Pipeline Tutorial

## Prerequisites

- Java 24 installed
- Docker Desktop running
- Basic Java knowledge
- Understanding of financial markets (helpful but not required)

## Module 1: RxJava Basics (2-3 hours)

### Exercise 1.1: Complete the MarketTick Model

1. Open `src/main/java/com/pipeline/models/MarketTick.java`
2. Add the missing getters and setters
3. Implement the `isExpensive()` method
4. Run tests: `./gradlew test --tests MarketTickTest`

### Exercise 1.2: Create Your First Observable

1. Open `src/main/java/com/pipeline/ingester/MarketDataSimulator.java`
2. Implement `generateTicks()` method:
   ```java
   public Observable<MarketTick> generateTicks(String symbol) {
       BigDecimal basePrice = getBasePrice(symbol);
       return Observable.interval(100, TimeUnit.MILLISECONDS)
           .map(tick -> {
               BigDecimal newPrice = simulatePriceMovement(basePrice);
               return new MarketTick(symbol, newPrice, 
                   random.nextLong(1000, 10000), "NYSE");
           });
   }
   ```

3. Create a test to verify tick generation
4. Run the application and observe logs

### Exercise 1.3: Subscribe and Transform

Create a subscriber that:
- Filters expensive stocks (> $100)
- Maps to a summary string
- Logs each tick

## Module 2: Backpressure & Concurrency (2-3 hours)

### Exercise 2.1: Merge Multiple Streams

Implement `generateMultiSymbolTicks()`:
```java
public Observable<MarketTick> generateMultiSymbolTicks() {
    return Observable.merge(
        symbols.stream()
            .map(this::generateTicks)
            .collect(Collectors.toList())
    );
}
```

### Exercise 2.2: Handle Backpressure

Convert Observable to Flowable for backpressure:
```java
public Flowable<MarketTick> generateHighFrequencyTicks(String symbol, int ticksPerSecond) {
    long intervalMs = 1000 / ticksPerSecond;
    return Flowable.interval(intervalMs, TimeUnit.MILLISECONDS)
        .onBackpressureLatest()
        .map(tick -> createMarketTick(symbol));
}
```

### Exercise 2.3: Use Proper Schedulers

Apply schedulers for I/O and computation:
```java
observable
    .subscribeOn(Schedulers.io())
    .observeOn(Schedulers.computation())
    .map(this::expensiveCalculation)
    .observeOn(AndroidSchedulers.mainThread())
    .subscribe(this::updateUI);
```

## Module 3: Complex Operators (3-4 hours)

### Exercise 3.1: Moving Average

Implement a simple moving average:
```java
public Observable<BigDecimal> calculateMovingAverage(Observable<MarketTick> ticks, int windowSize) {
    return ticks
        .map(MarketTick::getPrice)
        .window(windowSize, 1)
        .flatMap(window -> window.toList())
        .map(prices -> prices.stream()
            .reduce(BigDecimal.ZERO, BigDecimal::add)
            .divide(BigDecimal.valueOf(prices.size()), RoundingMode.HALF_UP));
}
```

### Exercise 3.2: MACD Indicator

Build MACD using `combineLatest()`:
```java
Observable<BigDecimal> ema12 = calculateEMA(ticks, 12);
Observable<BigDecimal> ema26 = calculateEMA(ticks, 26);

Observable<BigDecimal> macd = Observable.combineLatest(
    ema12, ema26,
    (fast, slow) -> fast.subtract(slow)
);
```

### Exercise 3.3: Risk Monitoring

Use `scan()` for cumulative calculations:
```java
observable
    .scan(new RiskMetrics(), (metrics, tick) -> {
        metrics.updateWithTick(tick);
        return metrics;
    })
    .filter(metrics -> metrics.isRiskThresholdExceeded())
    .subscribe(this::alertRiskManager);
```

## Module 4: APIs - gRPC & WebFlux (2-3 hours)

### Exercise 4.1: Create gRPC Service

1. Define the service in `proto/market_data.proto`
2. Implement the service with RxJava streams
3. Test with BloomRPC or grpcurl

### Exercise 4.2: WebFlux Endpoints

Create reactive REST endpoints:
```java
@GetMapping(value = "/ticks", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
public Flux<MarketTick> streamTicks() {
    return Flux.from(marketDataSimulator.generateMultiSymbolTicks());
}
```

### Exercise 4.3: Type Conversion

Convert between RxJava and Reactor:
```java
// RxJava to Reactor
Flux<T> flux = Flux.from(observable.toFlowable(BackpressureStrategy.BUFFER));

// Reactor to RxJava
Observable<T> observable = Observable.fromPublisher(flux);
```

## Module 5: Data Integration (2-3 hours)

### Exercise 5.1: R2DBC Repository

Create reactive repository:
```java
@Repository
public interface MarketTickRepository extends ReactiveCrudRepository<MarketTick, UUID> {
    Flux<MarketTick> findBySymbolAndTimestampBetween(
        String symbol, Instant start, Instant end);
}
```

### Exercise 5.2: Redis Caching

Implement reactive caching:
```java
@Service
public class MarketDataCache {
    @Autowired
    private ReactiveRedisTemplate<String, MarketTick> redisTemplate;
    
    public Mono<MarketTick> getLatestTick(String symbol) {
        return redisTemplate.opsForValue().get("tick:" + symbol);
    }
}
```

### Exercise 5.3: Kafka Integration

Create Kafka producer/consumer with RxJava:
```java
@Component
public class KafkaMarketDataProducer {
    public void sendTick(MarketTick tick) {
        kafkaTemplate.send("market-ticks", tick.getSymbol(), tick)
            .addCallback(
                result -> log.debug("Sent tick: {}", tick),
                ex -> log.error("Failed to send tick", ex)
            );
    }
}
```

## Module 6: Production Patterns (3-4 hours)

### Exercise 6.1: Circuit Breaker

Implement circuit breaker pattern:
```java
Observable<MarketData> fetchWithCircuitBreaker(String symbol) {
    return Observable.defer(() -> externalApi.fetchData(symbol))
        .timeout(5, TimeUnit.SECONDS)
        .retry(3)
        .onErrorResumeNext(throwable -> {
            circuitBreaker.recordFailure();
            return Observable.just(MarketData.offline(symbol));
        });
}
```

### Exercise 6.2: Metrics Collection

Add Micrometer metrics:
```java
@Component
public class MetricsCollector {
    private final Counter tickCounter;
    private final Timer processingTimer;
    
    public void recordTick(MarketTick tick) {
        tickCounter.increment();
        Timer.Sample sample = Timer.start();
        // Process tick
        sample.stop(processingTimer);
    }
}
```

### Exercise 6.3: Graceful Shutdown

Implement shutdown handling:
```java
@PreDestroy
public void shutdown() {
    compositeDisposable.dispose();
    executorService.shutdown();
    try {
        if (!executorService.awaitTermination(30, TimeUnit.SECONDS)) {
            executorService.shutdownNow();
        }
    } catch (InterruptedException e) {
        executorService.shutdownNow();
    }
}
```

## Testing Your Implementation

### Unit Tests
```bash
./gradlew test
```

### Integration Tests
```bash
./gradlew integrationTest
```

### Performance Tests
```bash
./gradlew jmh
```

## Troubleshooting

### Common Issues

1. **OutOfMemoryError**: Check for unbounded buffers
2. **MissingBackpressureException**: Add backpressure strategy
3. **Thread starvation**: Review scheduler usage
4. **Memory leaks**: Ensure proper subscription disposal

### Debugging Tips

- Enable RxJava assembly tracking for better stack traces
- Use `doOnNext()`, `doOnError()` for debugging
- Monitor thread names to verify scheduler behavior
- Use `.blockingSubscribe()` for testing only

## Next Steps

1. Implement a full order book with bid/ask matching
2. Add WebSocket support for real-time updates
3. Create a dashboard with real-time charts
4. Implement more complex trading strategies
5. Add authentication and authorization
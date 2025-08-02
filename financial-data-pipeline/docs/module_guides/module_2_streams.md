# Module 2: Backpressure & Concurrency

## Overview
This module covers advanced stream management techniques essential for high-volume financial data processing. You'll learn to handle backpressure, implement concurrent processing, and optimize performance for real-time market data streams.

## Learning Objectives
- Understand and handle backpressure in reactive streams
- Use schedulers for concurrent processing
- Merge and combine multiple data streams
- Optimize performance for high-frequency trading systems
- Implement flow control strategies

## Duration: 2-3 hours

## Prerequisites
- Completion of Module 1: RxJava Basics
- Understanding of Java concurrency basics
- Familiarity with thread pools and executors

## Key Concepts

### 1. Backpressure
Backpressure occurs when data is produced faster than it can be consumed. In financial systems, this happens with:
- High-frequency market data feeds
- Burst trading activity
- Multiple exchange connections
- Real-time risk calculations

### 2. Schedulers
RxJava Schedulers control which threads execute operations:
- **Schedulers.io()**: I/O operations (network, disk)
- **Schedulers.computation()**: CPU-intensive work
- **Schedulers.newThread()**: New thread per subscription
- **Schedulers.single()**: Single reusable thread
- **Schedulers.trampoline()**: Current thread, queued
- **AndroidSchedulers.mainThread()**: UI thread (Android)

### 3. Stream Coordination
- **merge()**: Combine multiple streams
- **concat()**: Sequential stream combination
- **zip()**: Pair items from multiple streams
- **combineLatest()**: Latest values from each stream

## Hands-On Exercises

### Exercise 2.1: Handling Backpressure with Flowable

**Task**: Convert high-frequency Observable to Flowable with backpressure handling

```java
public class HighFrequencyMarketData {
    
    // Problem: Observable can overwhelm slow consumers
    public Observable<MarketTick> createUnboundedStream() {
        return Observable.create(emitter -> {
            // Simulate ultra-fast market data
            while (!emitter.isDisposed()) {
                emitter.onNext(generateRandomTick());
                // No delay - will flood consumer!
            }
        });
    }
    
    // Solution: Use Flowable with backpressure strategy
    public Flowable<MarketTick> createBackpressureAwareStream() {
        return Flowable.create(emitter -> {
            // Check if consumer can handle more data
            while (!emitter.isCancelled()) {
                if (emitter.requested() > 0) {
                    emitter.onNext(generateRandomTick());
                }
            }
        }, BackpressureStrategy.LATEST)
        .onBackpressureLatest(); // Keep only latest value when backed up
    }
    
    // Different backpressure strategies
    public void demonstrateStrategies() {
        // Strategy 1: Buffer with limit
        Flowable<MarketTick> buffered = createHighFrequencyTicks()
            .onBackpressureBuffer(10000, () -> {
                log.warn("Buffer overflow - dropping old ticks");
            });
            
        // Strategy 2: Drop oldest when backed up
        Flowable<MarketTick> dropOldest = createHighFrequencyTicks()
            .onBackpressureDrop(dropped -> {
                log.debug("Dropped tick: {}", dropped);
            });
            
        // Strategy 3: Keep only latest
        Flowable<MarketTick> latest = createHighFrequencyTicks()
            .onBackpressureLatest();
            
        // Strategy 4: Error on overflow
        Flowable<MarketTick> strict = createHighFrequencyTicks()
            .onBackpressureError();
    }
}
```

### Exercise 2.2: Concurrent Processing with Schedulers

**Task**: Implement parallel processing for multiple market data streams

```java
public class ConcurrentMarketProcessor {
    private final ExecutorService ioPool = Executors.newFixedThreadPool(10);
    private final ExecutorService computePool = Executors.newFixedThreadPool(
        Runtime.getRuntime().availableProcessors()
    );
    
    public void processMultipleExchanges() {
        List<String> exchanges = List.of("NYSE", "NASDAQ", "LSE", "TSE");
        
        Observable.fromIterable(exchanges)
            .flatMap(exchange -> 
                fetchMarketData(exchange)
                    .subscribeOn(Schedulers.from(ioPool))  // I/O on dedicated pool
                    .observeOn(Schedulers.from(computePool)) // Process on compute pool
            )
            .parallel(4)  // Process 4 streams in parallel
            .runOn(Schedulers.computation())
            .map(this::enrichTick)
            .filter(this::isValidTick)
            .sequential()  // Merge back to sequential stream
            .subscribe(
                tick -> persistTick(tick),
                error -> log.error("Processing error", error)
            );
    }
    
    // Demonstrate thread switching
    public void demonstrateSchedulers() {
        log.info("Starting on thread: {}", Thread.currentThread().getName());
        
        Observable.just("AAPL", "GOOGL", "MSFT")
            .doOnNext(symbol -> log.info("Initial: {} on {}", 
                symbol, Thread.currentThread().getName()))
            .subscribeOn(Schedulers.io())
            .doOnNext(symbol -> log.info("After subscribeOn: {} on {}", 
                symbol, Thread.currentThread().getName()))
            .observeOn(Schedulers.computation())
            .map(this::fetchQuote)
            .doOnNext(quote -> log.info("After observeOn: {} on {}", 
                quote, Thread.currentThread().getName()))
            .observeOn(Schedulers.single())
            .subscribe(quote -> log.info("Final: {} on {}", 
                quote, Thread.currentThread().getName()));
    }
    
    // Custom scheduler for specialized thread pool
    public Scheduler createTradingScheduler() {
        ThreadFactory threadFactory = new ThreadFactoryBuilder()
            .setNameFormat("trading-pool-%d")
            .setDaemon(false)
            .setPriority(Thread.MAX_PRIORITY)
            .build();
            
        ExecutorService executor = Executors.newFixedThreadPool(
            20, threadFactory
        );
        
        return Schedulers.from(executor);
    }
}
```

### Exercise 2.3: Merging Multiple Market Streams

**Task**: Combine market data from multiple sources

```java
public class MultiExchangeAggregator {
    
    // Merge streams from multiple exchanges
    public Observable<MarketTick> aggregateAllExchanges() {
        Observable<MarketTick> nyse = createExchangeFeed("NYSE");
        Observable<MarketTick> nasdaq = createExchangeFeed("NASDAQ");
        Observable<MarketTick> lse = createExchangeFeed("LSE");
        
        return Observable.merge(nyse, nasdaq, lse)
            .doOnNext(tick -> log.debug("Merged tick: {}", tick));
    }
    
    // Combine latest prices from all exchanges
    public Observable<BestPrice> calculateNBBO(String symbol) {
        Observable<MarketTick> nyse = getSymbolFeed("NYSE", symbol);
        Observable<MarketTick> nasdaq = getSymbolFeed("NASDAQ", symbol);
        Observable<MarketTick> bats = getSymbolFeed("BATS", symbol);
        
        return Observable.combineLatest(
            Arrays.asList(nyse, nasdaq, bats),
            ticks -> {
                List<MarketTick> tickList = Arrays.asList(ticks)
                    .stream()
                    .map(obj -> (MarketTick) obj)
                    .collect(Collectors.toList());
                    
                return calculateBestPrice(tickList);
            }
        );
    }
    
    // Zip order book updates
    public Observable<OrderBookSnapshot> synchronizeOrderBooks() {
        Observable<BidUpdate> bids = getBidStream();
        Observable<AskUpdate> asks = getAskStream();
        
        return Observable.zip(
            bids.buffer(100, TimeUnit.MILLISECONDS),
            asks.buffer(100, TimeUnit.MILLISECONDS),
            (bidList, askList) -> new OrderBookSnapshot(bidList, askList)
        );
    }
    
    // Handle different stream rates
    public Observable<MarketTick> handleSlowConsumer() {
        return createFastProducer()
            .sample(100, TimeUnit.MILLISECONDS)  // Sample every 100ms
            .onBackpressureLatest()  // Keep latest if backed up
            .observeOn(Schedulers.computation(), false, 1000); // Buffer size
    }
}
```

### Exercise 2.4: Flow Control Patterns

**Task**: Implement advanced flow control for market data

```java
public class FlowControlPatterns {
    
    // Adaptive sampling based on load
    public Flowable<MarketTick> adaptiveSampling(Flowable<MarketTick> source) {
        return source
            .window(1, TimeUnit.SECONDS)
            .flatMap(window -> 
                window.count()
                    .flatMapPublisher(count -> {
                        if (count > 1000) {
                            // High load: aggressive sampling
                            return window.sample(50, TimeUnit.MILLISECONDS);
                        } else if (count > 100) {
                            // Medium load: moderate sampling
                            return window.sample(10, TimeUnit.MILLISECONDS);
                        } else {
                            // Low load: pass through
                            return window;
                        }
                    })
            );
    }
    
    // Circuit breaker for overload protection
    public Observable<MarketTick> withCircuitBreaker(Observable<MarketTick> source) {
        AtomicInteger errorCount = new AtomicInteger(0);
        AtomicBoolean circuitOpen = new AtomicBoolean(false);
        
        return source
            .flatMap(tick -> {
                if (circuitOpen.get()) {
                    return Observable.empty(); // Drop when circuit open
                }
                return Observable.just(tick);
            })
            .doOnError(error -> {
                if (errorCount.incrementAndGet() > 5) {
                    circuitOpen.set(true);
                    log.error("Circuit breaker opened due to errors");
                    
                    // Reset after 30 seconds
                    Observable.timer(30, TimeUnit.SECONDS)
                        .subscribe(x -> {
                            circuitOpen.set(false);
                            errorCount.set(0);
                            log.info("Circuit breaker reset");
                        });
                }
            })
            .retry();
    }
    
    // Conflation: combine bursts into single update
    public Observable<List<MarketTick>> conflateUpdates(Observable<MarketTick> source) {
        return source
            .buffer(100, TimeUnit.MILLISECONDS)
            .filter(list -> !list.isEmpty())
            .map(ticks -> {
                // Group by symbol and keep latest
                return ticks.stream()
                    .collect(Collectors.toMap(
                        MarketTick::getSymbol,
                        Function.identity(),
                        (existing, replacement) -> replacement
                    ))
                    .values()
                    .stream()
                    .collect(Collectors.toList());
            });
    }
}
```

### Exercise 2.5: Performance Benchmarking

**Task**: Measure and optimize stream performance

```java
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@State(Scope.Benchmark)
public class StreamPerformanceBenchmark {
    
    @Param({"1000", "10000", "100000"})
    private int itemCount;
    
    private Flowable<MarketTick> source;
    
    @Setup
    public void setup() {
        source = Flowable.range(0, itemCount)
            .map(i -> generateTick());
    }
    
    @Benchmark
    public void sequentialProcessing() {
        source
            .map(this::enrichTick)
            .filter(this::isValid)
            .blockingSubscribe();
    }
    
    @Benchmark
    public void parallelProcessing() {
        source
            .parallel(4)
            .runOn(Schedulers.computation())
            .map(this::enrichTick)
            .filter(this::isValid)
            .sequential()
            .blockingSubscribe();
    }
    
    @Benchmark
    public void withBackpressure() {
        source
            .onBackpressureBuffer(10000)
            .observeOn(Schedulers.computation(), false, 128)
            .map(this::enrichTick)
            .filter(this::isValid)
            .blockingSubscribe();
    }
}
```

## Common Patterns

### 1. Multi-Threading Best Practices

```java
public class ThreadingBestPractices {
    // DO: Use appropriate schedulers
    public Observable<ProcessedData> goodThreading() {
        return fetchFromDatabase()           // I/O operation
            .subscribeOn(Schedulers.io())    // Run on I/O thread
            .observeOn(Schedulers.computation()) // Switch for CPU work
            .map(this::complexCalculation)   // CPU-intensive
            .observeOn(Schedulers.single())  // Serialize updates
            .doOnNext(this::updateState);    // Thread-safe updates
    }
    
    // DON'T: Block threads or create too many
    public Observable<Data> badThreading() {
        return Observable.create(emitter -> {
            // BAD: Blocking in create
            Data data = blockingDatabaseCall();
            emitter.onNext(data);
        })
        .subscribeOn(Schedulers.newThread()); // BAD: New thread each time
    }
}
```

### 2. Backpressure Strategy Selection

```java
public class BackpressureStrategyGuide {
    
    public Flowable<MarketTick> chooseStrategy(StreamCharacteristics characteristics) {
        Flowable<MarketTick> base = createBaseStream();
        
        if (characteristics.isLossyOk() && characteristics.isLatestValueImportant()) {
            // Market data: latest price matters most
            return base.onBackpressureLatest();
            
        } else if (characteristics.isLossyOk() && !characteristics.isOrderImportant()) {
            // Monitoring: can drop some metrics
            return base.onBackpressureDrop();
            
        } else if (!characteristics.isLossyOk() && characteristics.hasMemory()) {
            // Orders: must not lose, can buffer
            return base.onBackpressureBuffer(100000);
            
        } else {
            // Critical: fail fast on overload
            return base.onBackpressureError();
        }
    }
}
```

## Best Practices

1. **Choose Correct Scheduler**
   - I/O operations: `Schedulers.io()`
   - CPU work: `Schedulers.computation()`
   - UI updates: `AndroidSchedulers.mainThread()`
   - Sequential operations: `Schedulers.single()`

2. **Handle Backpressure Appropriately**
   - Financial quotes: Use `onBackpressureLatest()`
   - Order flow: Use `onBackpressureBuffer()` with alerts
   - Metrics: Use `onBackpressureDrop()`

3. **Optimize Thread Usage**
   - Reuse thread pools via custom schedulers
   - Avoid `Schedulers.newThread()` in loops
   - Use `parallel()` for CPU-bound parallel work

4. **Monitor Performance**
   - Track dropped items in backpressure
   - Monitor thread pool saturation
   - Use metrics for queue sizes

## Troubleshooting

### Common Issues

1. **MissingBackpressureException**
   ```java
   // Problem: Observable → Flowable without strategy
   Observable.interval(1, TimeUnit.MILLISECONDS)
       .toFlowable() // ERROR!
   
   // Solution: Specify strategy
   Observable.interval(1, TimeUnit.MILLISECONDS)
       .toFlowable(BackpressureStrategy.LATEST)
   ```

2. **Thread Starvation**
   ```java
   // Problem: Blocking on computation thread
   .observeOn(Schedulers.computation())
   .map(data -> {
       return blockingIoCall(data); // BAD!
   })
   
   // Solution: Use appropriate scheduler
   .observeOn(Schedulers.io())
   .map(data -> blockingIoCall(data))
   ```

3. **Memory Issues with Buffering**
   ```java
   // Problem: Unbounded buffer
   .onBackpressureBuffer() // Can cause OOM!
   
   // Solution: Bounded buffer with overflow handling
   .onBackpressureBuffer(10000, 
       () -> log.error("Buffer overflow!"),
       BackpressureOverflowStrategy.DROP_OLDEST)
   ```

## Assignment

Create a multi-exchange market data aggregator that:
1. Connects to 3 simulated exchanges with different data rates
2. Handles backpressure appropriately for each stream
3. Merges streams and calculates best bid/offer (NBBO)
4. Processes data in parallel while maintaining order per symbol
5. Implements circuit breaker for overload protection
6. Measures and reports throughput metrics

## Next Module Preview

In Module 3, you'll learn:
- Advanced RxJava operators for financial calculations
- Window and buffer operations for time-series analysis
- Custom operators for domain-specific logic
- Complex event processing patterns
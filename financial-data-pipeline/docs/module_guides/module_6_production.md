# Module 6: Production Patterns

## Overview
This final module covers essential patterns and practices for running reactive financial systems in production. You'll learn resilience patterns, monitoring strategies, performance optimization, and operational best practices.

## Learning Objectives
- Implement circuit breakers and retry mechanisms
- Add comprehensive monitoring and observability
- Optimize performance for production workloads
- Handle graceful shutdowns and resource cleanup
- Design for high availability and fault tolerance

## Duration: 3-4 hours

## Prerequisites
- Completion of Modules 1-5
- Understanding of distributed systems concepts
- Familiarity with monitoring and metrics

## Key Concepts

### 1. Resilience Patterns
- **Circuit Breaker**: Prevent cascading failures
- **Retry**: Handle transient failures
- **Timeout**: Bound operation duration
- **Bulkhead**: Isolate failures
- **Fallback**: Provide degraded service

### 2. Observability
- **Metrics**: Quantitative measurements
- **Tracing**: Request flow tracking
- **Logging**: Event recording
- **Health Checks**: System status

### 3. Performance
- **Resource Pooling**: Connection and thread management
- **Caching**: Reduce load on systems
- **Batching**: Efficient processing
- **Async I/O**: Non-blocking operations

## Hands-On Exercises

### Exercise 6.1: Circuit Breaker Implementation

**Task**: Implement circuit breaker pattern for external services

```java
@Service
public class ResilientMarketDataService {
    
    private final CircuitBreaker circuitBreaker;
    private final Retry retry;
    private final TimeLimiter timeLimiter;
    
    public ResilientMarketDataService() {
        // Circuit breaker configuration
        this.circuitBreaker = CircuitBreaker.ofDefaults("marketData");
        circuitBreaker.getEventPublisher()
            .onStateTransition(event -> 
                log.info("Circuit breaker state transition: {}", event));
        
        // Retry configuration
        this.retry = Retry.of("marketData", RetryConfig.custom()
            .maxAttempts(3)
            .waitDuration(Duration.ofMillis(500))
            .retryExceptions(IOException.class, TimeoutException.class)
            .ignoreExceptions(BusinessException.class)
            .retryOnResult(response -> response == null)
            .build());
            
        // Time limiter configuration
        this.timeLimiter = TimeLimiter.of(TimeLimiterConfig.custom()
            .timeoutDuration(Duration.ofSeconds(5))
            .build());
    }
    
    // Apply resilience patterns to external API call
    public Observable<MarketData> fetchMarketData(String symbol) {
        return Observable.defer(() -> {
            Supplier<MarketData> supplier = CircuitBreaker
                .decorateSupplier(circuitBreaker, () -> callExternalApi(symbol));
                
            supplier = Retry.decorateSupplier(retry, supplier);
            
            Callable<MarketData> callable = TimeLimiter
                .decorateFutureSupplier(timeLimiter, 
                    () -> CompletableFuture.supplyAsync(supplier));
            
            return Observable.fromCallable(callable);
        })
        .doOnError(error -> {
            if (circuitBreaker.getState() == CircuitBreaker.State.OPEN) {
                log.warn("Circuit breaker is OPEN for symbol: {}", symbol);
            }
        })
        .onErrorResumeNext(error -> {
            log.error("All retries exhausted for symbol: {}", symbol, error);
            return getCachedData(symbol)
                .switchIfEmpty(Observable.just(MarketData.unavailable(symbol)));
        });
    }
    
    // Bulkhead pattern for resource isolation
    public Observable<MarketData> fetchWithBulkhead(String symbol) {
        Bulkhead bulkhead = Bulkhead.of("marketDataBulkhead", 
            BulkheadConfig.custom()
                .maxConcurrentCalls(10)
                .maxWaitDuration(Duration.ofMillis(100))
                .build());
                
        return Observable.defer(() -> 
            Observable.fromCallable(
                Bulkhead.decorateCallable(bulkhead, () -> callExternalApi(symbol))
            )
        );
    }
    
    // Combining multiple resilience patterns
    public Observable<EnrichedMarketData> getEnrichedData(String symbol) {
        // Primary data source with circuit breaker
        Observable<MarketData> primary = fetchMarketData(symbol)
            .timeout(3, TimeUnit.SECONDS);
            
        // Fallback to secondary source
        Observable<MarketData> secondary = Observable.defer(() -> 
            fetchSecondaryData(symbol)
        ).timeout(5, TimeUnit.SECONDS);
        
        // News data with separate circuit breaker
        Observable<List<NewsItem>> news = fetchNews(symbol)
            .onErrorReturn(Collections.emptyList());
            
        return Observable.zip(
            primary.onErrorResumeNext(secondary),
            news,
            (marketData, newsItems) -> EnrichedMarketData.builder()
                .marketData(marketData)
                .news(newsItems)
                .dataQuality(calculateDataQuality(marketData))
                .build()
        );
    }
    
    // Adaptive retry with exponential backoff
    public Observable<MarketData> fetchWithAdaptiveRetry(String symbol) {
        return Observable.defer(() -> callExternalApiObservable(symbol))
            .retryWhen(errors -> errors
                .zipWith(Observable.range(1, 4), (error, retryCount) -> {
                    if (retryCount >= 4) {
                        throw new RuntimeException("Max retries exceeded", error);
                    }
                    
                    long delay = (long) Math.pow(2, retryCount) * 100;
                    log.warn("Retry {} after {}ms for symbol: {}", 
                        retryCount, delay, symbol);
                    return delay;
                })
                .flatMap(delay -> Observable.timer(delay, TimeUnit.MILLISECONDS))
            );
    }
}
```

### Exercise 6.2: Comprehensive Monitoring

**Task**: Implement monitoring with Micrometer

```java
@Component
public class MarketDataMetrics {
    
    private final MeterRegistry registry;
    private final Map<String, AtomicInteger> activeStreams = new ConcurrentHashMap<>();
    
    @PostConstruct
    public void initializeMetrics() {
        // Custom gauge for active streams
        Gauge.builder("market.streams.active", activeStreams, Map::size)
            .description("Number of active market data streams")
            .register(registry);
    }
    
    // Wrap Observable with metrics
    public <T> Observable<T> monitored(Observable<T> source, String name, Tags tags) {
        return Observable.defer(() -> {
            Timer.Sample sample = Timer.start(registry);
            AtomicLong itemCount = new AtomicLong(0);
            AtomicBoolean completed = new AtomicBoolean(false);
            
            return source
                .doOnSubscribe(d -> {
                    registry.counter(name + ".started", tags).increment();
                    activeStreams.computeIfAbsent(name, k -> new AtomicInteger(0))
                        .incrementAndGet();
                })
                .doOnNext(item -> {
                    itemCount.incrementAndGet();
                    registry.counter(name + ".items", tags).increment();
                })
                .doOnError(error -> {
                    Tags errorTags = tags.and("error", error.getClass().getSimpleName());
                    registry.counter(name + ".errors", errorTags).increment();
                    sample.stop(registry.timer(name + ".duration.error", errorTags));
                })
                .doOnComplete(() -> {
                    completed.set(true);
                    sample.stop(registry.timer(name + ".duration.success", tags));
                    registry.counter(name + ".completed", tags).increment();
                    
                    // Record throughput
                    long duration = sample.stop(registry.timer(name + ".duration", tags));
                    if (duration > 0) {
                        double throughput = itemCount.get() / (duration / 1_000_000_000.0);
                        registry.gauge(name + ".throughput", tags, throughput);
                    }
                })
                .doFinally(() -> {
                    activeStreams.get(name).decrementAndGet();
                    if (!completed.get()) {
                        registry.counter(name + ".cancelled", tags).increment();
                    }
                });
        });
    }
    
    // Market-specific metrics
    public void recordTick(MarketTick tick) {
        Tags tags = Tags.of(
            "symbol", tick.getSymbol(),
            "exchange", tick.getExchange()
        );
        
        // Price metrics
        registry.gauge("market.price.latest", tags, tick.getPrice().doubleValue());
        
        // Volume metrics
        registry.counter("market.volume.total", tags).increment(tick.getVolume());
        
        // Latency metrics
        long latency = Instant.now().toEpochMilli() - tick.getTimestamp().toEpochMilli();
        registry.timer("market.tick.latency", tags).record(latency, TimeUnit.MILLISECONDS);
        
        // Distribution summary for prices
        registry.summary("market.price.distribution", tags).record(tick.getPrice().doubleValue());
    }
    
    // Performance metrics
    @EventListener
    public void handlePerformanceEvent(PerformanceEvent event) {
        Tags tags = Tags.of(
            "operation", event.getOperation(),
            "status", event.isSuccess() ? "success" : "failure"
        );
        
        registry.timer("performance.operation", tags)
            .record(event.getDuration(), TimeUnit.MILLISECONDS);
            
        if (event.getMemoryUsed() > 0) {
            registry.gauge("performance.memory", tags, event.getMemoryUsed());
        }
    }
}

// Custom health indicator
@Component
public class MarketDataHealthIndicator implements ReactiveHealthIndicator {
    
    private final MarketDataService marketDataService;
    private final CircuitBreaker circuitBreaker;
    
    @Override
    public Mono<Health> health() {
        return marketDataService.checkConnectivity()
            .map(connected -> {
                Health.Builder builder = connected ? Health.up() : Health.down();
                
                return builder
                    .withDetail("circuit_breaker", circuitBreaker.getState())
                    .withDetail("failure_rate", circuitBreaker.getMetrics().getFailureRate())
                    .withDetail("slow_call_rate", circuitBreaker.getMetrics().getSlowCallRate())
                    .build();
            })
            .timeout(Duration.ofSeconds(5))
            .onErrorReturn(Health.down()
                .withException(new Exception("Health check timed out"))
                .build()
            );
    }
}
```

### Exercise 6.3: Distributed Tracing

**Task**: Implement distributed tracing with Sleuth and Zipkin

```java
@Component
public class TracingConfiguration {
    
    @Bean
    public Sampler defaultSampler() {
        return Sampler.ALWAYS_SAMPLE;
    }
    
    // Custom trace propagation for RxJava
    @Bean
    public ObservableTraceOperator traceOperator(Tracer tracer) {
        return new ObservableTraceOperator(tracer);
    }
}

public class ObservableTraceOperator {
    
    private final Tracer tracer;
    
    public <T> Observable<T> apply(Observable<T> source, String operationName) {
        return Observable.defer(() -> {
            Span span = tracer.nextSpan()
                .name(operationName)
                .start();
                
            return source
                .doOnSubscribe(d -> {
                    span.tag("stream.started", Instant.now().toString());
                })
                .doOnNext(item -> {
                    span.event("item.processed");
                })
                .doOnError(error -> {
                    span.error(error);
                    span.tag("error.type", error.getClass().getSimpleName());
                })
                .doOnComplete(() -> {
                    span.tag("stream.completed", Instant.now().toString());
                })
                .doFinally(() -> {
                    span.end();
                });
        });
    }
}

@Service
public class TracedMarketDataService {
    
    private final ObservableTraceOperator traceOperator;
    private final Tracer tracer;
    
    public Observable<MarketTick> getTracedMarketData(String symbol) {
        return fetchMarketData(symbol)
            .compose(obs -> traceOperator.apply(obs, "fetch-market-data"))
            .flatMap(tick -> enrichWithMetadata(tick)
                .compose(obs -> traceOperator.apply(obs, "enrich-metadata"))
            )
            .flatMap(enriched -> validateAndStore(enriched)
                .compose(obs -> traceOperator.apply(obs, "validate-store"))
            );
    }
    
    // Propagate trace context across thread boundaries
    public Observable<MarketTick> processWithTracing(Observable<MarketTick> source) {
        return source
            .observeOn(Schedulers.io())
            .map(tick -> {
                try (Tracer.SpanInScope ws = tracer.withSpan(
                    tracer.currentSpan().start())) {
                    
                    // Processing with trace context
                    return processTick(tick);
                }
            });
    }
}
```

### Exercise 6.4: Performance Optimization

**Task**: Optimize reactive streams for production

```java
@Service
public class OptimizedMarketDataProcessor {
    
    // Object pooling for high-frequency allocations
    private final ObjectPool<MarketTickBuilder> tickBuilderPool = 
        new GenericObjectPool<>(new MarketTickBuilderFactory());
        
    // Optimized processing pipeline
    public Observable<ProcessedMarketData> processOptimized(
            Observable<RawMarketData> source) {
        
        return source
            // Batch for efficiency
            .buffer(100, 10, TimeUnit.MILLISECONDS)
            .filter(batch -> !batch.isEmpty())
            
            // Parallel processing
            .flatMap(batch -> Observable.fromIterable(batch)
                .parallel(Runtime.getRuntime().availableProcessors())
                .runOn(Schedulers.computation())
                .map(this::processWithPooledObjects)
                .sequential()
            )
            
            // Conflation for slow consumers
            .onBackpressureLatest()
            
            // Share computation results
            .cache(1)
            
            // Efficient serialization
            .map(this::serializeEfficiently);
    }
    
    private ProcessedMarketData processWithPooledObjects(RawMarketData raw) {
        MarketTickBuilder builder = null;
        try {
            builder = tickBuilderPool.borrowObject();
            return builder
                .reset()
                .withSymbol(raw.getSymbol())
                .withPrice(raw.getPrice())
                .withVolume(raw.getVolume())
                .build();
        } catch (Exception e) {
            throw new RuntimeException("Failed to process market data", e);
        } finally {
            if (builder != null) {
                try {
                    tickBuilderPool.returnObject(builder);
                } catch (Exception e) {
                    log.error("Failed to return builder to pool", e);
                }
            }
        }
    }
    
    // Memory-efficient aggregation
    public Observable<MarketSummary> aggregateEfficiently(
            Observable<MarketTick> source) {
        
        return source
            .scan(new EfficientAggregator(), (agg, tick) -> {
                agg.add(tick);
                return agg;
            })
            .sample(1, TimeUnit.SECONDS)
            .map(EfficientAggregator::toSummary)
            .distinctUntilChanged();
    }
    
    // Optimize database queries
    public Observable<MarketTick> optimizedQuery(String symbol, Instant from, Instant to) {
        return Observable.create(emitter -> {
            // Use cursor-based pagination
            AtomicReference<UUID> lastId = new AtomicReference<>(null);
            AtomicBoolean hasMore = new AtomicBoolean(true);
            
            while (hasMore.get() && !emitter.isDisposed()) {
                List<MarketTick> batch = repository
                    .findByCursor(symbol, from, to, lastId.get(), 1000)
                    .block();
                    
                if (batch.isEmpty()) {
                    hasMore.set(false);
                } else {
                    batch.forEach(emitter::onNext);
                    lastId.set(batch.get(batch.size() - 1).getId());
                }
            }
            
            emitter.onComplete();
        }).subscribeOn(Schedulers.io());
    }
}

// JVM tuning configuration
@Configuration
public class JvmOptimizationConfig {
    
    @PostConstruct
    public void configureJvm() {
        // Enable string deduplication
        System.setProperty("jdk.internal.vm.StringDeduplication", "true");
        
        // Configure G1GC for low latency
        System.setProperty("XX:+UseG1GC", "true");
        System.setProperty("XX:MaxGCPauseMillis", "50");
        System.setProperty("XX:G1HeapRegionSize", "32m");
        
        // Enable JIT compiler optimizations
        System.setProperty("XX:+TieredCompilation", "true");
        System.setProperty("XX:TieredStopAtLevel", "4");
    }
}
```

### Exercise 6.5: Graceful Shutdown

**Task**: Implement proper shutdown handling

```java
@Component
public class GracefulShutdownHandler implements ApplicationListener<ContextClosedEvent> {
    
    private final CompositeDisposable activeSubscriptions = new CompositeDisposable();
    private final AtomicBoolean shuttingDown = new AtomicBoolean(false);
    private final CountDownLatch shutdownLatch = new CountDownLatch(1);
    
    @Override
    public void onApplicationEvent(ContextClosedEvent event) {
        log.info("Initiating graceful shutdown");
        shuttingDown.set(true);
        
        try {
            // Stop accepting new requests
            stopAcceptingRequests();
            
            // Wait for in-flight requests to complete
            waitForInFlightRequests();
            
            // Cleanup resources
            cleanupResources();
            
            log.info("Graceful shutdown completed");
        } catch (Exception e) {
            log.error("Error during shutdown", e);
        } finally {
            shutdownLatch.countDown();
        }
    }
    
    private void stopAcceptingRequests() {
        // Signal health check failure
        HealthIndicatorRegistry registry = applicationContext
            .getBean(HealthIndicatorRegistry.class);
        registry.unregister("marketData");
        
        // Stop Kafka consumers
        kafkaListenerEndpointRegistry.stop();
        
        // Close WebSocket connections
        webSocketSessionManager.closeAllSessions();
    }
    
    private void waitForInFlightRequests() throws InterruptedException {
        log.info("Waiting for in-flight requests to complete");
        
        int maxWaitSeconds = 30;
        int waited = 0;
        
        while (getActiveRequestCount() > 0 && waited < maxWaitSeconds) {
            Thread.sleep(1000);
            waited++;
            log.info("Active requests: {}", getActiveRequestCount());
        }
        
        if (getActiveRequestCount() > 0) {
            log.warn("Forcing shutdown with {} active requests", getActiveRequestCount());
        }
    }
    
    private void cleanupResources() {
        // Dispose all RxJava subscriptions
        log.info("Disposing {} active subscriptions", activeSubscriptions.size());
        activeSubscriptions.dispose();
        
        // Shutdown executor services
        scheduledExecutorService.shutdown();
        try {
            if (!scheduledExecutorService.awaitTermination(10, TimeUnit.SECONDS)) {
                scheduledExecutorService.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduledExecutorService.shutdownNow();
        }
        
        // Close database connections
        if (connectionFactory instanceof Closeable) {
            try {
                ((Closeable) connectionFactory).close();
            } catch (IOException e) {
                log.error("Error closing connection factory", e);
            }
        }
        
        // Flush metrics
        meterRegistry.close();
    }
    
    // Wrapper for managed subscriptions
    public Disposable managedSubscribe(Observable<?> observable, Consumer<Object> onNext) {
        if (shuttingDown.get()) {
            throw new IllegalStateException("Application is shutting down");
        }
        
        Disposable subscription = observable.subscribe(
            onNext,
            error -> log.error("Subscription error", error),
            () -> log.debug("Subscription completed")
        );
        
        activeSubscriptions.add(subscription);
        return subscription;
    }
}

// Shutdown-aware service
@Service
public class ShutdownAwareMarketDataService {
    
    private final GracefulShutdownHandler shutdownHandler;
    
    public Observable<MarketTick> getMarketData(String symbol) {
        return Observable.create(emitter -> {
            // Check if shutting down
            if (shutdownHandler.isShuttingDown()) {
                emitter.onError(new ServiceUnavailableException("Service is shutting down"));
                return;
            }
            
            // Register for cleanup
            Disposable subscription = marketDataSource.subscribe(
                emitter::onNext,
                emitter::onError,
                emitter::onComplete
            );
            
            emitter.setDisposable(subscription);
            shutdownHandler.register(subscription);
        });
    }
}
```

### Exercise 6.6: Production Deployment Configuration

**Task**: Configure application for production deployment

```yaml
# application-prod.yml
spring:
  application:
    name: financial-data-pipeline
    
  profiles:
    active: prod
    
  # Reactive Web configuration
  webflux:
    base-path: /api
    
  # R2DBC configuration
  r2dbc:
    url: r2dbc:postgresql://db-prod.example.com:5432/financial_data
    username: ${DB_USERNAME}
    password: ${DB_PASSWORD}
    pool:
      initial-size: 20
      max-size: 50
      max-idle-time: 30m
      validation-query: SELECT 1
      
  # Redis configuration
  redis:
    cluster:
      nodes: redis-1:6379,redis-2:6379,redis-3:6379
    lettuce:
      pool:
        max-active: 100
        max-idle: 50
        min-idle: 20
        
  # Kafka configuration
  kafka:
    bootstrap-servers: kafka-1:9092,kafka-2:9092,kafka-3:9092
    producer:
      acks: all
      retries: 3
      compression-type: snappy
      batch-size: 65536
    consumer:
      enable-auto-commit: false
      max-poll-records: 500
      
# Server configuration
server:
  port: 8080
  compression:
    enabled: true
    mime-types: application/json,application/xml,text/html,text/xml,text/plain
  http2:
    enabled: true
    
# Management endpoints
management:
  endpoints:
    web:
      exposure:
        include: health,info,metrics,prometheus
  endpoint:
    health:
      show-details: when-authorized
  metrics:
    export:
      prometheus:
        enabled: true
    distribution:
      percentiles-histogram:
        http.server.requests: true
        
# Resilience4j configuration
resilience4j:
  circuitbreaker:
    configs:
      default:
        sliding-window-size: 100
        minimum-number-of-calls: 50
        failure-rate-threshold: 50
        wait-duration-in-open-state: 60s
        slow-call-rate-threshold: 50
        slow-call-duration-threshold: 2s
        
  retry:
    configs:
      default:
        max-attempts: 3
        wait-duration: 1s
        retry-exceptions:
          - java.io.IOException
          - java.net.SocketTimeoutException
          
  bulkhead:
    configs:
      default:
        max-concurrent-calls: 100
        max-wait-duration: 100ms
        
# Logging configuration
logging:
  level:
    com.pipeline: INFO
    io.r2dbc.postgresql: WARN
    org.springframework.data.r2dbc: WARN
  pattern:
    console: "%d{ISO8601} [%thread] %-5level %logger{36} - %msg%n"
  file:
    name: /var/log/financial-pipeline/app.log
    max-size: 100MB
    max-history: 30
```

## Best Practices Summary

1. **Resilience**
   - Always use circuit breakers for external calls
   - Implement proper retry strategies
   - Provide meaningful fallbacks
   - Set appropriate timeouts

2. **Monitoring**
   - Track key business metrics
   - Monitor technical metrics (latency, throughput)
   - Implement comprehensive health checks
   - Use distributed tracing

3. **Performance**
   - Use object pooling for high-frequency allocations
   - Implement efficient batching
   - Optimize thread pool sizes
   - Profile and tune JVM settings

4. **Operations**
   - Implement graceful shutdown
   - Use feature flags for gradual rollouts
   - Maintain backward compatibility
   - Document operational procedures

## Production Checklist

- [ ] Circuit breakers configured for all external services
- [ ] Retry policies defined with exponential backoff
- [ ] Comprehensive metrics and monitoring
- [ ] Distributed tracing enabled
- [ ] Health checks implemented
- [ ] Graceful shutdown handling
- [ ] Resource pools properly sized
- [ ] JVM tuned for production workload
- [ ] Security headers configured
- [ ] API rate limiting enabled
- [ ] Database connection pooling optimized
- [ ] Cache eviction policies defined
- [ ] Log aggregation configured
- [ ] Alerts and dashboards created
- [ ] Runbooks documented

## Assignment

Build a production-ready market data service that:
1. Implements all resilience patterns (circuit breaker, retry, timeout)
2. Adds comprehensive monitoring and metrics
3. Includes distributed tracing
4. Optimizes performance for high throughput
5. Handles graceful shutdown properly
6. Includes production configuration and deployment scripts

## Course Completion

Congratulations! You've completed all six modules of the Financial Data Pipeline course. You now have the knowledge to build production-ready reactive systems for financial data processing using RxJava, Spring Boot, and modern cloud-native patterns.

### Next Steps
- Build your own trading system using these patterns
- Contribute to open-source reactive projects
- Explore advanced topics like CQRS and Event Sourcing
- Learn about regulatory compliance for financial systems
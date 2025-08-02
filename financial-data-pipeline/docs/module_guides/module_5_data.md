# Module 5: Data Integration

## Overview
This module covers reactive data integration patterns for financial systems. You'll learn to connect databases, message queues, and caching systems while maintaining reactive principles throughout the data pipeline.

## Learning Objectives
- Implement reactive database access with R2DBC
- Build reactive caching with Redis
- Integrate Apache Kafka for event streaming
- Handle distributed transactions reactively
- Design data persistence strategies for financial systems

## Duration: 2-3 hours

## Prerequisites
- Completion of Modules 1-4
- Basic understanding of SQL and NoSQL databases
- Familiarity with message queue concepts

## Key Concepts

### 1. Reactive Database Access
- **R2DBC**: Reactive Relational Database Connectivity
- **Connection pooling**: Non-blocking connection management
- **Transactions**: Reactive transaction handling
- **Batch operations**: Efficient bulk processing

### 2. Caching Strategies
- **Cache-aside**: Load data on cache miss
- **Write-through**: Update cache and database together
- **Write-behind**: Async database updates
- **TTL management**: Time-based expiration

### 3. Event Streaming
- **Producers**: Publishing market events
- **Consumers**: Processing event streams
- **Partitioning**: Scalable event distribution
- **Exactly-once**: Delivery guarantees

## Hands-On Exercises

### Exercise 5.1: R2DBC Repository Implementation

**Task**: Create reactive repositories for market data

```java
@Repository
public class ReactiveMarketTickRepository {
    
    private final R2dbcEntityTemplate template;
    private final DatabaseClient databaseClient;
    
    // Basic CRUD operations
    public Mono<MarketTick> save(MarketTick tick) {
        return template.insert(tick)
            .doOnSuccess(saved -> log.debug("Saved tick: {}", saved))
            .doOnError(error -> log.error("Failed to save tick", error));
    }
    
    public Flux<MarketTick> findBySymbol(String symbol) {
        return template.select(MarketTick.class)
            .matching(Query.query(Criteria.where("symbol").is(symbol)))
            .all();
    }
    
    // Custom query with pagination
    public Flux<MarketTick> findBySymbolAndTimeRange(
            String symbol, Instant start, Instant end, int limit, int offset) {
        
        String sql = """
            SELECT * FROM market_ticks 
            WHERE symbol = :symbol 
            AND timestamp BETWEEN :start AND :end
            ORDER BY timestamp DESC
            LIMIT :limit OFFSET :offset
            """;
            
        return databaseClient.sql(sql)
            .bind("symbol", symbol)
            .bind("start", start)
            .bind("end", end)
            .bind("limit", limit)
            .bind("offset", offset)
            .map((row, metadata) -> MarketTick.builder()
                .id(row.get("id", UUID.class))
                .symbol(row.get("symbol", String.class))
                .price(row.get("price", BigDecimal.class))
                .volume(row.get("volume", Long.class))
                .timestamp(row.get("timestamp", Instant.class))
                .exchange(row.get("exchange", String.class))
                .build()
            )
            .all();
    }
    
    // Batch insert for high-volume data
    public Mono<Integer> batchInsert(List<MarketTick> ticks) {
        if (ticks.isEmpty()) {
            return Mono.just(0);
        }
        
        String sql = """
            INSERT INTO market_ticks (id, symbol, price, volume, timestamp, exchange)
            VALUES (:id, :symbol, :price, :volume, :timestamp, :exchange)
            """;
        
        return Flux.fromIterable(ticks)
            .flatMap(tick -> databaseClient.sql(sql)
                .bind("id", tick.getId())
                .bind("symbol", tick.getSymbol())
                .bind("price", tick.getPrice())
                .bind("volume", tick.getVolume())
                .bind("timestamp", tick.getTimestamp())
                .bind("exchange", tick.getExchange())
                .fetch()
                .rowsUpdated()
            )
            .reduce(0, Integer::sum);
    }
    
    // Aggregation queries
    public Mono<MarketSummary> getMarketSummary(String symbol, Duration period) {
        String sql = """
            SELECT 
                symbol,
                COUNT(*) as tick_count,
                MIN(price) as low,
                MAX(price) as high,
                AVG(price) as average,
                SUM(volume) as total_volume,
                FIRST_VALUE(price) OVER (ORDER BY timestamp) as open,
                LAST_VALUE(price) OVER (ORDER BY timestamp) as close
            FROM market_ticks
            WHERE symbol = :symbol 
            AND timestamp > :since
            GROUP BY symbol
            """;
            
        Instant since = Instant.now().minus(period);
        
        return databaseClient.sql(sql)
            .bind("symbol", symbol)
            .bind("since", since)
            .map((row, metadata) -> MarketSummary.builder()
                .symbol(row.get("symbol", String.class))
                .tickCount(row.get("tick_count", Long.class))
                .low(row.get("low", BigDecimal.class))
                .high(row.get("high", BigDecimal.class))
                .average(row.get("average", BigDecimal.class))
                .totalVolume(row.get("total_volume", Long.class))
                .open(row.get("open", BigDecimal.class))
                .close(row.get("close", BigDecimal.class))
                .period(period)
                .build()
            )
            .one();
    }
    
    // Reactive transaction example
    @Transactional
    public Mono<OrderExecution> executeOrder(Order order) {
        return checkBalance(order.getAccountId(), order.getTotalAmount())
            .flatMap(hasBalance -> {
                if (!hasBalance) {
                    return Mono.error(new InsufficientBalanceException());
                }
                
                return saveOrder(order)
                    .flatMap(savedOrder -> updateAccountBalance(
                        order.getAccountId(), 
                        order.getTotalAmount().negate()
                    ))
                    .flatMap(updated -> createExecution(order))
                    .doOnSuccess(execution -> 
                        log.info("Order executed: {}", execution))
                    .doOnError(error -> 
                        log.error("Order execution failed", error));
            });
    }
}

// Configuration for R2DBC
@Configuration
@EnableR2dbcRepositories
@EnableTransactionManagement
public class R2dbcConfig extends AbstractR2dbcConfiguration {
    
    @Bean
    public ConnectionFactory connectionFactory() {
        return ConnectionFactories.get(
            ConnectionFactoryOptions.builder()
                .option(DRIVER, "postgresql")
                .option(HOST, "localhost")
                .option(PORT, 5432)
                .option(USER, "postgres")
                .option(PASSWORD, "password")
                .option(DATABASE, "financial_data")
                .option(MAX_SIZE, 20)
                .option(INITIAL_SIZE, 10)
                .build()
        );
    }
    
    @Bean
    public R2dbcCustomConversions r2dbcCustomConversions() {
        List<Converter<?, ?>> converters = Arrays.asList(
            new BigDecimalToDoubleConverter(),
            new DoubleToBigDecimalConverter(),
            new InstantToTimestampConverter(),
            new TimestampToInstantConverter()
        );
        return new R2dbcCustomConversions(
            getStoreConversions(), 
            converters
        );
    }
}
```

### Exercise 5.2: Redis Reactive Caching

**Task**: Implement reactive caching layer

```java
@Service
public class ReactiveMarketDataCache {
    
    private final ReactiveRedisTemplate<String, MarketTick> redisTemplate;
    private final ReactiveValueOperations<String, MarketTick> valueOps;
    private final ReactiveHashOperations<String, String, MarketTick> hashOps;
    
    public ReactiveMarketDataCache(ReactiveRedisTemplate<String, MarketTick> redisTemplate) {
        this.redisTemplate = redisTemplate;
        this.valueOps = redisTemplate.opsForValue();
        this.hashOps = redisTemplate.opsForHash();
    }
    
    // Cache latest tick for each symbol
    public Mono<MarketTick> cacheLatestTick(MarketTick tick) {
        String key = "tick:latest:" + tick.getSymbol();
        
        return valueOps.set(key, tick, Duration.ofMinutes(5))
            .thenReturn(tick)
            .doOnSuccess(t -> log.debug("Cached latest tick: {}", t));
    }
    
    public Mono<MarketTick> getLatestTick(String symbol) {
        String key = "tick:latest:" + symbol;
        return valueOps.get(key);
    }
    
    // Sliding window cache for recent ticks
    public Mono<Long> addToRecentTicks(MarketTick tick) {
        String key = "ticks:recent:" + tick.getSymbol();
        double score = tick.getTimestamp().toEpochMilli();
        
        return redisTemplate.opsForZSet()
            .add(key, tick, score)
            .flatMap(added -> {
                // Keep only last hour of data
                Instant cutoff = Instant.now().minus(1, ChronoUnit.HOURS);
                return redisTemplate.opsForZSet()
                    .removeRangeByScore(key, 0, cutoff.toEpochMilli());
            });
    }
    
    public Flux<MarketTick> getRecentTicks(String symbol, int count) {
        String key = "ticks:recent:" + symbol;
        
        return redisTemplate.opsForZSet()
            .reverseRange(key, 0, count - 1)
            .cast(MarketTick.class);
    }
    
    // Distributed cache warming
    public Flux<MarketTick> warmCache(List<String> symbols) {
        return Flux.fromIterable(symbols)
            .parallel()
            .runOn(Schedulers.parallel())
            .flatMap(symbol -> marketDataService.getLatestTicks(symbol, 100))
            .flatMap(tick -> cacheLatestTick(tick)
                .then(addToRecentTicks(tick))
                .thenReturn(tick)
            )
            .sequential()
            .doOnComplete(() -> log.info("Cache warming completed"));
    }
    
    // Cache-aside pattern with reactive fallback
    public Mono<MarketTick> getWithCacheFallback(String symbol) {
        return getLatestTick(symbol)
            .switchIfEmpty(
                marketDataService.fetchLatestTick(symbol)
                    .flatMap(this::cacheLatestTick)
            )
            .timeout(Duration.ofMillis(100))
            .onErrorResume(error -> {
                log.warn("Cache timeout, fetching from database", error);
                return marketDataService.fetchLatestTick(symbol);
            });
    }
    
    // Pub/Sub for cache invalidation
    public Mono<Void> publishCacheInvalidation(String symbol) {
        return redisTemplate
            .convertAndSend("cache:invalidate", symbol)
            .then();
    }
    
    @EventListener
    public void handleCacheInvalidation(String symbol) {
        String key = "tick:latest:" + symbol;
        redisTemplate.delete(key).subscribe();
    }
}

// Redis configuration
@Configuration
@EnableRedisReactiveRepositories
public class RedisConfig {
    
    @Bean
    public LettuceConnectionFactory redisConnectionFactory() {
        RedisStandaloneConfiguration config = new RedisStandaloneConfiguration();
        config.setHostName("localhost");
        config.setPort(6379);
        
        LettuceClientConfiguration clientConfig = LettuceClientConfiguration.builder()
            .commandTimeout(Duration.ofSeconds(2))
            .shutdownTimeout(Duration.ZERO)
            .build();
            
        return new LettuceConnectionFactory(config, clientConfig);
    }
    
    @Bean
    public ReactiveRedisTemplate<String, MarketTick> reactiveRedisTemplate(
            LettuceConnectionFactory connectionFactory) {
        
        Jackson2JsonRedisSerializer<MarketTick> serializer = 
            new Jackson2JsonRedisSerializer<>(MarketTick.class);
            
        RedisSerializationContext<String, MarketTick> context = 
            RedisSerializationContext.<String, MarketTick>newSerializationContext()
                .key(StringRedisSerializer.UTF_8)
                .value(serializer)
                .hashKey(StringRedisSerializer.UTF_8)
                .hashValue(serializer)
                .build();
                
        return new ReactiveRedisTemplate<>(connectionFactory, context);
    }
}
```

### Exercise 5.3: Kafka Integration

**Task**: Implement reactive Kafka producer and consumer

```java
@Service
public class ReactiveKafkaService {
    
    private final ReactiveKafkaProducerTemplate<String, MarketTick> kafkaProducer;
    private final ReactiveKafkaConsumerTemplate<String, MarketTick> kafkaConsumer;
    
    // Producer - publish market ticks
    public Mono<SenderResult<Void>> publishTick(MarketTick tick) {
        return kafkaProducer.send("market-ticks", tick.getSymbol(), tick)
            .doOnSuccess(result -> {
                RecordMetadata metadata = result.recordMetadata();
                log.debug("Published to topic {} partition {} offset {}",
                    metadata.topic(), metadata.partition(), metadata.offset());
            })
            .doOnError(error -> log.error("Failed to publish tick", error));
    }
    
    // Batch producer for high throughput
    public Flux<SenderResult<Void>> publishBatch(Flux<MarketTick> ticks) {
        return ticks
            .map(tick -> SenderRecord.create(
                new ProducerRecord<>("market-ticks", tick.getSymbol(), tick),
                tick.getId()
            ))
            .buffer(100)  // Batch size
            .flatMap(batch -> kafkaProducer.send(Flux.fromIterable(batch)));
    }
    
    // Consumer - process market ticks
    public Flux<MarketTick> consumeTicks(String consumerGroup) {
        return kafkaConsumer
            .receiveAutoAck()
            .concatMap(consumerRecord -> {
                MarketTick tick = consumerRecord.value();
                
                return processTickReactively(tick)
                    .thenReturn(tick)
                    .doOnError(error -> {
                        log.error("Error processing tick: {}", tick, error);
                        // Send to DLQ
                        sendToDeadLetterQueue(consumerRecord).subscribe();
                    })
                    .onErrorResume(error -> Mono.empty());
            })
            .retryWhen(Retry.backoff(3, Duration.ofSeconds(1)));
    }
    
    // Exactly-once processing with transactions
    @Transactional
    public Flux<MarketTick> consumeWithExactlyOnce() {
        return kafkaConsumer
            .receiveExactlyOnce(kafkaTransactionManager)
            .concatMap(receiverRecord -> {
                MarketTick tick = receiverRecord.value();
                
                return marketDataRepository.save(tick)
                    .flatMap(saved -> marketDataCache.cacheLatestTick(saved))
                    .map(cached -> receiverRecord.receiverOffset())
                    .flatMap(offset -> offset.commit())
                    .thenReturn(tick);
            });
    }
    
    // Stream processing with windowing
    public Flux<AggregatedMarketData> processWithWindowing() {
        return consumeTicks("aggregator-group")
            .window(Duration.ofSeconds(10))
            .flatMap(window -> 
                window.groupBy(MarketTick::getSymbol)
                    .flatMap(grouped -> 
                        grouped.reduce(new MarketAggregator(), (agg, tick) -> {
                            agg.addTick(tick);
                            return agg;
                        })
                        .map(agg -> agg.toAggregatedData(grouped.key()))
                    )
            );
    }
    
    private Mono<Void> sendToDeadLetterQueue(ConsumerRecord<String, MarketTick> record) {
        ProducerRecord<String, MarketTick> dlqRecord = new ProducerRecord<>(
            "market-ticks-dlq",
            record.key(),
            record.value()
        );
        
        // Add original topic and error info to headers
        dlqRecord.headers()
            .add("original-topic", record.topic().getBytes())
            .add("original-partition", String.valueOf(record.partition()).getBytes())
            .add("original-offset", String.valueOf(record.offset()).getBytes())
            .add("error-timestamp", Instant.now().toString().getBytes());
            
        return kafkaProducer.send(dlqRecord).then();
    }
}

// Kafka configuration
@Configuration
@EnableKafka
public class KafkaConfig {
    
    @Bean
    public ReactiveKafkaProducerTemplate<String, MarketTick> reactiveKafkaProducer() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy");
        
        return new ReactiveKafkaProducerTemplate<>(
            SenderOptions.create(props)
        );
    }
    
    @Bean
    public ReactiveKafkaConsumerTemplate<String, MarketTick> reactiveKafkaConsumer() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "market-data-processor");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(JsonDeserializer.TRUSTED_PACKAGES, "com.pipeline.models");
        
        ReceiverOptions<String, MarketTick> receiverOptions = 
            ReceiverOptions.<String, MarketTick>create(props)
                .subscription(Collections.singleton("market-ticks"));
                
        return new ReactiveKafkaConsumerTemplate<>(receiverOptions);
    }
}
```

### Exercise 5.4: Data Pipeline Integration

**Task**: Build complete reactive data pipeline

```java
@Service
public class ReactiveDataPipeline {
    
    private final ReactiveMarketTickRepository repository;
    private final ReactiveMarketDataCache cache;
    private final ReactiveKafkaService kafkaService;
    
    // Complete pipeline: Kafka -> Processing -> Database -> Cache
    public void startPipeline() {
        kafkaService.consumeTicks("pipeline-group")
            .parallel(4)
            .runOn(Schedulers.parallel())
            .flatMap(this::enrichTick)
            .filter(this::validateTick)
            .sequential()
            .buffer(100, Duration.ofSeconds(1))  // Batch for efficiency
            .flatMap(batch -> saveAndCacheBatch(batch))
            .subscribe(
                result -> log.info("Processed batch of {} ticks", result),
                error -> log.error("Pipeline error", error)
            );
    }
    
    private Mono<MarketTick> enrichTick(MarketTick tick) {
        return Mono.zip(
            getPreviousClose(tick.getSymbol()),
            getVWAP(tick.getSymbol()),
            getTradingVolume(tick.getSymbol())
        ).map(tuple -> {
            tick.setPreviousClose(tuple.getT1());
            tick.setVwap(tuple.getT2());
            tick.setDayVolume(tuple.getT3());
            return tick;
        });
    }
    
    private Mono<Integer> saveAndCacheBatch(List<MarketTick> batch) {
        return repository.batchInsert(batch)
            .flatMap(count -> {
                // Update cache for each symbol
                return Flux.fromIterable(batch)
                    .groupBy(MarketTick::getSymbol)
                    .flatMap(group -> 
                        group.reduce((t1, t2) -> 
                            t1.getTimestamp().isAfter(t2.getTimestamp()) ? t1 : t2
                        )
                        .flatMap(latest -> cache.cacheLatestTick(latest))
                    )
                    .then(Mono.just(count));
            });
    }
    
    // Reactive join across data sources
    public Mono<EnrichedMarketData> getEnrichedData(String symbol) {
        return Mono.zip(
            cache.getLatestTick(symbol)
                .switchIfEmpty(repository.findLatestBySymbol(symbol)),
            repository.getMarketSummary(symbol, Duration.ofHours(24)),
            cache.getRecentTicks(symbol, 100).collectList(),
            getNewsEvents(symbol)
        ).map(tuple -> EnrichedMarketData.builder()
            .latestTick(tuple.getT1())
            .dailySummary(tuple.getT2())
            .recentTicks(tuple.getT3())
            .newsEvents(tuple.getT4())
            .build()
        );
    }
    
    // Distributed transaction pattern
    @Transactional
    public Mono<TradeExecution> executeTrade(TradeOrder order) {
        return validateOrder(order)
            .flatMap(valid -> {
                // Start distributed transaction
                return Mono.zip(
                    repository.saveOrder(order),
                    updateAccountBalance(order),
                    publishOrderEvent(order)
                ).flatMap(results -> {
                    // All succeeded, commit
                    return createExecution(order);
                })
                .doOnError(error -> {
                    // Rollback by publishing compensation event
                    publishCompensationEvent(order).subscribe();
                });
            });
    }
}
```

### Exercise 5.5: Performance Monitoring

**Task**: Add metrics and monitoring to data layer

```java
@Component
public class DataLayerMetrics {
    
    private final MeterRegistry meterRegistry;
    
    // Repository metrics
    public <T> Mono<T> measureMono(String name, Mono<T> mono) {
        return Mono.defer(() -> {
            long start = System.currentTimeMillis();
            
            return mono
                .doOnSuccess(result -> {
                    long duration = System.currentTimeMillis() - start;
                    meterRegistry.timer(name + ".success")
                        .record(duration, TimeUnit.MILLISECONDS);
                })
                .doOnError(error -> {
                    long duration = System.currentTimeMillis() - start;
                    meterRegistry.timer(name + ".error")
                        .record(duration, TimeUnit.MILLISECONDS);
                    meterRegistry.counter(name + ".error.count")
                        .increment();
                });
        });
    }
    
    // Cache metrics
    @EventListener
    public void recordCacheMetrics(CacheEvent event) {
        if (event.isHit()) {
            meterRegistry.counter("cache.hits", "cache", event.getCacheName())
                .increment();
        } else {
            meterRegistry.counter("cache.misses", "cache", event.getCacheName())
                .increment();
        }
    }
    
    // Connection pool metrics
    @Bean
    public ConnectionPoolMetrics connectionPoolMetrics(ConnectionFactory connectionFactory) {
        if (connectionFactory instanceof ConnectionPool) {
            ConnectionPool pool = (ConnectionPool) connectionFactory;
            
            Gauge.builder("db.connections.active", pool, ConnectionPool::activeConnections)
                .register(meterRegistry);
                
            Gauge.builder("db.connections.idle", pool, ConnectionPool::idleConnections)
                .register(meterRegistry);
                
            Gauge.builder("db.connections.pending", pool, ConnectionPool::pendingConnections)
                .register(meterRegistry);
        }
        
        return new ConnectionPoolMetrics();
    }
}
```

## Best Practices

1. **Connection Management**
   - Use connection pooling appropriately
   - Monitor pool metrics
   - Set reasonable timeouts
   - Handle connection failures gracefully

2. **Caching Strategy**
   - Choose appropriate TTLs
   - Implement cache warming
   - Handle cache misses efficiently
   - Monitor hit/miss ratios

3. **Message Queue Integration**
   - Use appropriate acknowledgment modes
   - Implement proper error handling
   - Consider message ordering requirements
   - Monitor consumer lag

4. **Transaction Management**
   - Keep transactions short
   - Use saga pattern for distributed transactions
   - Implement compensation logic
   - Monitor transaction metrics

## Troubleshooting

### Common Issues

1. **Connection Pool Exhaustion**
   ```java
   // Problem: Not releasing connections
   databaseClient.sql("SELECT * FROM table")
       .fetch().all()
       .subscribe();  // Connection leak!
   
   // Solution: Complete the stream
   databaseClient.sql("SELECT * FROM table")
       .fetch().all()
       .collectList()
       .subscribe();
   ```

2. **Cache Stampede**
   ```java
   // Problem: Multiple threads loading same data
   return cache.get(key)
       .switchIfEmpty(loadFromDatabase(key));
   
   // Solution: Use cache loader with lock
   return cache.get(key)
       .switchIfEmpty(
           Mono.defer(() -> loadFromDatabase(key))
               .cache()  // Share result
       );
   ```

3. **Kafka Rebalancing**
   ```java
   // Configure session timeout appropriately
   props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, "30000");
   props.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, "10000");
   ```

## Assignment

Create a complete data integration layer that:
1. Implements R2DBC repositories for all domain entities
2. Adds Redis caching with appropriate strategies
3. Integrates Kafka for event streaming
4. Handles distributed transactions
5. Includes comprehensive error handling
6. Adds performance monitoring and metrics

## Next Module Preview

In Module 6, you'll learn:
- Production-ready patterns (circuit breakers, retries)
- Monitoring and observability
- Performance optimization
- Deployment considerations
# Module 4: APIs - gRPC & WebFlux

## Overview
This module covers building reactive APIs for financial data distribution. You'll learn to implement both REST and gRPC endpoints, handle streaming data, and convert between different reactive frameworks.

## Learning Objectives
- Build reactive REST APIs with Spring WebFlux
- Implement gRPC services with bidirectional streaming
- Convert between RxJava and Project Reactor
- Handle WebSocket connections for real-time updates
- Design APIs for financial data distribution

## Duration: 2-3 hours

## Prerequisites
- Completion of Modules 1-3
- Basic understanding of REST and RPC concepts
- Familiarity with Protocol Buffers (helpful)

## Key Concepts

### 1. Reactive Web Stack
- **Spring WebFlux**: Reactive web framework
- **Project Reactor**: Spring's reactive library (Mono/Flux)
- **Netty**: Non-blocking I/O server
- **R2DBC**: Reactive database connectivity

### 2. gRPC Streaming Modes
- **Unary**: Single request, single response
- **Server streaming**: Single request, stream of responses
- **Client streaming**: Stream of requests, single response
- **Bidirectional streaming**: Stream to stream

### 3. API Design for Finance
- Real-time price feeds
- Historical data queries
- Order submission and tracking
- Risk metrics streaming

## Hands-On Exercises

### Exercise 4.1: WebFlux REST API

**Task**: Create reactive REST endpoints for market data

```java
@RestController
@RequestMapping("/api/v1/market")
public class MarketDataController {
    
    private final MarketDataService marketDataService;
    private final RxJavaReactorAdapter adapter = new RxJavaReactorAdapter();
    
    // Simple endpoint returning latest price
    @GetMapping("/price/{symbol}")
    public Mono<MarketPrice> getLatestPrice(@PathVariable String symbol) {
        return marketDataService.getLatestPrice(symbol)
            .map(tick -> new MarketPrice(
                tick.getSymbol(),
                tick.getPrice(),
                tick.getTimestamp()
            ))
            .as(adapter::observableToMono);
    }
    
    // Server-sent events for real-time prices
    @GetMapping(value = "/stream/{symbol}", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<ServerSentEvent<MarketTick>> streamPrices(@PathVariable String symbol) {
        return marketDataService.subscribeToPrices(symbol)
            .map(tick -> ServerSentEvent.<MarketTick>builder()
                .id(tick.getId().toString())
                .event("price-update")
                .data(tick)
                .build()
            )
            .as(adapter::observableToFlux);
    }
    
    // Streaming multiple symbols
    @GetMapping(value = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<MarketTick> streamAllPrices(
            @RequestParam(required = false) List<String> symbols) {
        
        Observable<MarketTick> stream = symbols != null && !symbols.isEmpty()
            ? marketDataService.subscribeToSymbols(symbols)
            : marketDataService.subscribeToAll();
            
        return Flux.from(stream.toFlowable(BackpressureStrategy.LATEST))
            .onBackpressureLatest()
            .onErrorResume(error -> {
                log.error("Stream error", error);
                return Flux.empty();
            });
    }
    
    // Historical data with pagination
    @GetMapping("/history/{symbol}")
    public Mono<Page<MarketTick>> getHistory(
            @PathVariable String symbol,
            @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant from,
            @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant to,
            @PageableDefault(size = 100) Pageable pageable) {
        
        return marketDataService.getHistoricalData(symbol, from, to)
            .skip(pageable.getOffset())
            .take(pageable.getPageSize())
            .toList()
            .map(content -> new PageImpl<>(
                content,
                pageable,
                marketDataService.countHistoricalData(symbol, from, to)
            ))
            .as(adapter::observableToMono);
    }
    
    // Aggregated statistics
    @GetMapping("/stats/{symbol}")
    public Mono<MarketStatistics> getStatistics(
            @PathVariable String symbol,
            @RequestParam(defaultValue = "1h") String period) {
        
        Duration duration = parsePeriod(period);
        
        return marketDataService.getTicksForPeriod(symbol, duration)
            .reduce(new StatisticsAccumulator(), (acc, tick) -> {
                acc.addTick(tick);
                return acc;
            })
            .map(acc -> acc.toStatistics())
            .as(adapter::observableToMono);
    }
    
    // WebSocket endpoint for bidirectional communication
    @MessageMapping("/trade")
    public Flux<TradeResponse> handleTrades(Flux<TradeRequest> requests) {
        return requests
            .flatMap(request -> {
                log.info("Received trade request: {}", request);
                
                return marketDataService.executeTrade(request)
                    .map(result -> new TradeResponse(
                        request.getRequestId(),
                        result.getStatus(),
                        result.getExecutionPrice(),
                        result.getMessage()
                    ))
                    .onErrorReturn(new TradeResponse(
                        request.getRequestId(),
                        "FAILED",
                        null,
                        "Trade execution failed"
                    ))
                    .as(adapter::observableToMono);
            });
    }
}

// Adapter for RxJava <-> Reactor conversion
@Component
public class RxJavaReactorAdapter {
    
    public <T> Mono<T> observableToMono(Observable<T> observable) {
        return Mono.from(observable.singleOrError().toFlowable());
    }
    
    public <T> Flux<T> observableToFlux(Observable<T> observable) {
        return Flux.from(observable.toFlowable(BackpressureStrategy.BUFFER));
    }
    
    public <T> Observable<T> monoToObservable(Mono<T> mono) {
        return Observable.fromPublisher(mono);
    }
    
    public <T> Observable<T> fluxToObservable(Flux<T> flux) {
        return Observable.fromPublisher(flux);
    }
}
```

### Exercise 4.2: gRPC Streaming Service

**Task**: Implement gRPC service with all streaming modes

First, define the protocol buffer:

```protobuf
syntax = "proto3";

package com.pipeline.grpc;

import "google/protobuf/timestamp.proto";
import "google/protobuf/empty.proto";

service MarketDataService {
    // Unary - single request/response
    rpc GetLatestPrice(PriceRequest) returns (PriceResponse);
    
    // Server streaming - real-time prices
    rpc StreamPrices(StreamRequest) returns (stream MarketTick);
    
    // Client streaming - batch order submission
    rpc SubmitOrders(stream OrderRequest) returns (OrderSummary);
    
    // Bidirectional streaming - interactive trading
    rpc TradingSession(stream TradeCommand) returns (stream TradeUpdate);
}

message PriceRequest {
    string symbol = 1;
}

message PriceResponse {
    string symbol = 1;
    double price = 2;
    int64 volume = 3;
    google.protobuf.Timestamp timestamp = 4;
}

message StreamRequest {
    repeated string symbols = 1;
    int32 interval_ms = 2;
}

message MarketTick {
    string id = 1;
    string symbol = 2;
    double price = 3;
    int64 volume = 4;
    string exchange = 5;
    google.protobuf.Timestamp timestamp = 6;
}

message OrderRequest {
    string id = 1;
    string symbol = 2;
    OrderSide side = 3;
    double quantity = 4;
    double price = 5;
    OrderType type = 6;
}

message OrderSummary {
    int32 total_orders = 1;
    int32 successful = 2;
    int32 failed = 3;
    repeated OrderResult results = 4;
}

message TradeCommand {
    oneof command {
        Subscribe subscribe = 1;
        Unsubscribe unsubscribe = 2;
        PlaceOrder place_order = 3;
        CancelOrder cancel_order = 4;
    }
}

message TradeUpdate {
    oneof update {
        MarketTick tick = 1;
        OrderStatus order_status = 2;
        PositionUpdate position = 3;
        ErrorMessage error = 4;
    }
}

enum OrderSide {
    BUY = 0;
    SELL = 1;
}

enum OrderType {
    MARKET = 0;
    LIMIT = 1;
    STOP = 2;
}
```

Now implement the service:

```java
@GrpcService
public class MarketDataGrpcService extends MarketDataServiceGrpc.MarketDataServiceImplBase {
    
    private final MarketDataService marketDataService;
    private final OrderService orderService;
    
    @Override
    public void getLatestPrice(PriceRequest request, 
                               StreamObserver<PriceResponse> responseObserver) {
        marketDataService.getLatestPrice(request.getSymbol())
            .map(tick -> PriceResponse.newBuilder()
                .setSymbol(tick.getSymbol())
                .setPrice(tick.getPrice().doubleValue())
                .setVolume(tick.getVolume())
                .setTimestamp(Timestamps.fromInstant(tick.getTimestamp()))
                .build()
            )
            .subscribe(
                responseObserver::onNext,
                error -> {
                    responseObserver.onError(
                        Status.INTERNAL
                            .withDescription(error.getMessage())
                            .asRuntimeException()
                    );
                },
                responseObserver::onCompleted
            );
    }
    
    @Override
    public void streamPrices(StreamRequest request,
                            StreamObserver<MarketTick> responseObserver) {
        
        Observable<com.pipeline.models.MarketTick> priceStream;
        
        if (request.getSymbolsList().isEmpty()) {
            priceStream = marketDataService.subscribeToAll();
        } else {
            priceStream = marketDataService.subscribeToSymbols(request.getSymbolsList());
        }
        
        Disposable subscription = priceStream
            .sample(request.getIntervalMs(), TimeUnit.MILLISECONDS)
            .map(this::convertToProto)
            .subscribe(
                responseObserver::onNext,
                error -> {
                    log.error("Stream error", error);
                    responseObserver.onError(
                        Status.INTERNAL
                            .withDescription("Stream failed")
                            .asRuntimeException()
                    );
                },
                responseObserver::onCompleted
            );
        
        // Handle client disconnection
        ServerCallStreamObserver<MarketTick> serverObserver = 
            (ServerCallStreamObserver<MarketTick>) responseObserver;
            
        serverObserver.setOnCancelHandler(subscription::dispose);
    }
    
    @Override
    public StreamObserver<OrderRequest> submitOrders(
            StreamObserver<OrderSummary> responseObserver) {
        
        return new StreamObserver<OrderRequest>() {
            private final List<OrderResult> results = new ArrayList<>();
            private final AtomicInteger successCount = new AtomicInteger(0);
            private final AtomicInteger failCount = new AtomicInteger(0);
            
            @Override
            public void onNext(OrderRequest orderRequest) {
                orderService.submitOrder(convertFromProto(orderRequest))
                    .subscribe(
                        result -> {
                            results.add(convertToProto(result));
                            if (result.isSuccessful()) {
                                successCount.incrementAndGet();
                            } else {
                                failCount.incrementAndGet();
                            }
                        },
                        error -> {
                            log.error("Order submission failed", error);
                            failCount.incrementAndGet();
                        }
                    );
            }
            
            @Override
            public void onError(Throwable throwable) {
                log.error("Client stream error", throwable);
                responseObserver.onError(throwable);
            }
            
            @Override
            public void onCompleted() {
                OrderSummary summary = OrderSummary.newBuilder()
                    .setTotalOrders(results.size())
                    .setSuccessful(successCount.get())
                    .setFailed(failCount.get())
                    .addAllResults(results)
                    .build();
                    
                responseObserver.onNext(summary);
                responseObserver.onCompleted();
            }
        };
    }
    
    @Override
    public StreamObserver<TradeCommand> tradingSession(
            StreamObserver<TradeUpdate> responseObserver) {
        
        TradingSession session = new TradingSession(responseObserver);
        
        return new StreamObserver<TradeCommand>() {
            @Override
            public void onNext(TradeCommand command) {
                switch (command.getCommandCase()) {
                    case SUBSCRIBE:
                        session.handleSubscribe(command.getSubscribe());
                        break;
                    case UNSUBSCRIBE:
                        session.handleUnsubscribe(command.getUnsubscribe());
                        break;
                    case PLACE_ORDER:
                        session.handlePlaceOrder(command.getPlaceOrder());
                        break;
                    case CANCEL_ORDER:
                        session.handleCancelOrder(command.getCancelOrder());
                        break;
                    default:
                        session.sendError("Unknown command type");
                }
            }
            
            @Override
            public void onError(Throwable throwable) {
                log.error("Trading session error", throwable);
                session.cleanup();
            }
            
            @Override
            public void onCompleted() {
                session.cleanup();
                responseObserver.onCompleted();
            }
        };
    }
    
    // Trading session handler
    private class TradingSession {
        private final StreamObserver<TradeUpdate> responseObserver;
        private final CompositeDisposable subscriptions = new CompositeDisposable();
        private final Map<String, Disposable> symbolSubscriptions = new HashMap<>();
        
        public TradingSession(StreamObserver<TradeUpdate> responseObserver) {
            this.responseObserver = responseObserver;
        }
        
        public void handleSubscribe(Subscribe subscribe) {
            String symbol = subscribe.getSymbol();
            
            if (!symbolSubscriptions.containsKey(symbol)) {
                Disposable sub = marketDataService.subscribeToPrices(symbol)
                    .map(tick -> TradeUpdate.newBuilder()
                        .setTick(convertToProto(tick))
                        .build()
                    )
                    .subscribe(
                        responseObserver::onNext,
                        error -> sendError("Failed to subscribe to " + symbol)
                    );
                    
                symbolSubscriptions.put(symbol, sub);
                subscriptions.add(sub);
            }
        }
        
        public void handleUnsubscribe(Unsubscribe unsubscribe) {
            String symbol = unsubscribe.getSymbol();
            Disposable sub = symbolSubscriptions.remove(symbol);
            if (sub != null) {
                sub.dispose();
            }
        }
        
        public void handlePlaceOrder(PlaceOrder placeOrder) {
            orderService.placeOrder(convertFromProto(placeOrder))
                .map(status -> TradeUpdate.newBuilder()
                    .setOrderStatus(convertToProto(status))
                    .build()
                )
                .subscribe(
                    responseObserver::onNext,
                    error -> sendError("Order placement failed: " + error.getMessage())
                );
        }
        
        public void sendError(String message) {
            responseObserver.onNext(
                TradeUpdate.newBuilder()
                    .setError(ErrorMessage.newBuilder()
                        .setMessage(message)
                        .setTimestamp(Timestamps.now())
                        .build())
                    .build()
            );
        }
        
        public void cleanup() {
            subscriptions.dispose();
        }
    }
}
```

### Exercise 4.3: WebSocket Implementation

**Task**: Create WebSocket endpoint for real-time bidirectional communication

```java
@Configuration
@EnableWebSocketMessageBroker
public class WebSocketConfig implements WebSocketMessageBrokerConfigurer {
    
    @Override
    public void configureMessageBroker(MessageBrokerRegistry config) {
        config.enableSimpleBroker("/topic", "/queue");
        config.setApplicationDestinationPrefixes("/app");
    }
    
    @Override
    public void registerStompEndpoints(StompEndpointRegistry registry) {
        registry.addEndpoint("/ws-market")
            .setAllowedOrigins("*")
            .withSockJS();
    }
}

@Controller
public class MarketWebSocketController {
    
    private final SimpMessagingTemplate messagingTemplate;
    private final MarketDataService marketDataService;
    
    @MessageMapping("/subscribe")
    public void subscribe(SubscriptionRequest request, SimpMessageHeaderAccessor headerAccessor) {
        String sessionId = headerAccessor.getSessionId();
        
        Disposable subscription = marketDataService
            .subscribeToPrices(request.getSymbol())
            .subscribe(tick -> {
                messagingTemplate.convertAndSendToUser(
                    sessionId,
                    "/queue/ticks",
                    tick
                );
            });
        
        // Store subscription for cleanup
        headerAccessor.getSessionAttributes()
            .put("subscription-" + request.getSymbol(), subscription);
    }
    
    @MessageMapping("/trade")
    @SendToUser("/queue/trade-updates")
    public Flux<TradeUpdate> executeTrade(TradeRequest request) {
        return Flux.create(sink -> {
            // Send immediate acknowledgment
            sink.next(new TradeUpdate("RECEIVED", request.getId()));
            
            // Execute trade
            marketDataService.executeTrade(request)
                .subscribe(
                    result -> {
                        sink.next(new TradeUpdate("EXECUTED", request.getId(), result));
                        sink.complete();
                    },
                    error -> {
                        sink.next(new TradeUpdate("FAILED", request.getId(), error.getMessage()));
                        sink.error(error);
                    }
                );
        });
    }
    
    @EventListener
    public void handleSessionDisconnect(SessionDisconnectEvent event) {
        // Clean up subscriptions
        Map<String, Object> attributes = event.getSessionId();
        attributes.entrySet().stream()
            .filter(entry -> entry.getKey().startsWith("subscription-"))
            .map(entry -> (Disposable) entry.getValue())
            .forEach(Disposable::dispose);
    }
}
```

### Exercise 4.4: API Versioning and Documentation

**Task**: Implement API versioning and OpenAPI documentation

```java
@Configuration
public class ApiVersioningConfig {
    
    @Bean
    public GroupedOpenApi v1Api() {
        return GroupedOpenApi.builder()
            .group("v1")
            .pathsToMatch("/api/v1/**")
            .build();
    }
    
    @Bean
    public GroupedOpenApi v2Api() {
        return GroupedOpenApi.builder()
            .group("v2")
            .pathsToMatch("/api/v2/**")
            .build();
    }
}

@RestController
@RequestMapping("/api/v2/market")
@Tag(name = "Market Data API v2", description = "Enhanced market data endpoints")
public class MarketDataControllerV2 {
    
    @Operation(summary = "Stream market data with filtering")
    @ApiResponses({
        @ApiResponse(responseCode = "200", description = "Successful stream"),
        @ApiResponse(responseCode = "400", description = "Invalid parameters")
    })
    @GetMapping(value = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<MarketTick> streamFilteredData(
            @Parameter(description = "Symbols to subscribe") 
            @RequestParam(required = false) List<String> symbols,
            @Parameter(description = "Minimum price threshold") 
            @RequestParam(required = false) BigDecimal minPrice,
            @Parameter(description = "Minimum volume threshold") 
            @RequestParam(required = false) Long minVolume) {
        
        Observable<MarketTick> stream = marketDataService.subscribeToSymbols(symbols);
        
        if (minPrice != null) {
            stream = stream.filter(tick -> tick.getPrice().compareTo(minPrice) >= 0);
        }
        
        if (minVolume != null) {
            stream = stream.filter(tick -> tick.getVolume() >= minVolume);
        }
        
        return Flux.from(stream.toFlowable(BackpressureStrategy.LATEST));
    }
}
```

### Exercise 4.5: Error Handling and Resilience

**Task**: Implement comprehensive error handling

```java
@ControllerAdvice
public class ApiErrorHandler {
    
    @ExceptionHandler(MarketDataException.class)
    public ResponseEntity<ErrorResponse> handleMarketDataException(MarketDataException e) {
        ErrorResponse error = new ErrorResponse(
            e.getCode(),
            e.getMessage(),
            Instant.now()
        );
        return ResponseEntity.status(e.getStatus()).body(error);
    }
    
    @ExceptionHandler(Exception.class)
    public ResponseEntity<ErrorResponse> handleGenericException(Exception e) {
        log.error("Unexpected error", e);
        ErrorResponse error = new ErrorResponse(
            "INTERNAL_ERROR",
            "An unexpected error occurred",
            Instant.now()
        );
        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(error);
    }
}

@Component
public class ResilientMarketDataService {
    
    private final CircuitBreaker circuitBreaker;
    
    public Observable<MarketTick> getResilientStream(String symbol) {
        return Observable.defer(() -> getMarketData(symbol))
            .lift(CircuitBreakerOperator.of(circuitBreaker))
            .timeout(5, TimeUnit.SECONDS)
            .retry(3)
            .onErrorResumeNext(error -> {
                log.error("Failed to get market data, using cache", error);
                return getCachedData(symbol);
            });
    }
}
```

## Best Practices

1. **API Design**
   - Use consistent naming conventions
   - Version APIs properly
   - Document all endpoints
   - Include rate limiting

2. **Streaming Considerations**
   - Handle backpressure appropriately
   - Implement heartbeats for long connections
   - Clean up resources on disconnect
   - Use compression for large payloads

3. **Error Handling**
   - Return meaningful error messages
   - Use appropriate HTTP status codes
   - Log errors for monitoring
   - Implement circuit breakers

4. **Security**
   - Authenticate all endpoints
   - Use TLS for all connections
   - Validate all inputs
   - Implement rate limiting

## Performance Optimization

```java
@Configuration
public class ApiPerformanceConfig {
    
    @Bean
    public WebClient webClient() {
        return WebClient.builder()
            .codecs(configurer -> {
                configurer.defaultCodecs().maxInMemorySize(10 * 1024 * 1024);
                configurer.defaultCodecs().enableLoggingRequestDetails(true);
            })
            .build();
    }
    
    @Bean
    public ConnectionProvider connectionProvider() {
        return ConnectionProvider.builder("custom")
            .maxConnections(500)
            .pendingAcquireMaxCount(1000)
            .pendingAcquireTimeout(Duration.ofSeconds(30))
            .maxIdleTime(Duration.ofSeconds(60))
            .build();
    }
}
```

## Troubleshooting

### Common Issues

1. **Memory Leaks in Streaming**
   ```java
   // Problem: Not disposing subscriptions
   observable.subscribe(observer);
   
   // Solution: Track and dispose
   Disposable sub = observable.subscribe(observer);
   // Later: sub.dispose();
   ```

2. **Blocking in Reactive Chain**
   ```java
   // Problem: Blocking call
   .map(data -> blockingService.process(data))
   
   // Solution: Use flatMap with Mono
   .flatMap(data -> Mono.fromCallable(() -> 
       blockingService.process(data))
       .subscribeOn(Schedulers.boundedElastic()))
   ```

3. **gRPC Deadline Issues**
   ```java
   // Set appropriate deadlines
   stub.withDeadlineAfter(30, TimeUnit.SECONDS)
       .streamPrices(request);
   ```

## Assignment

Build a complete API layer that:
1. Implements REST endpoints for all market data operations
2. Creates gRPC service with all four streaming modes
3. Adds WebSocket support for real-time updates
4. Includes proper error handling and resilience
5. Implements API versioning and documentation
6. Adds authentication and rate limiting

## Next Module Preview

In Module 5, you'll learn:
- Reactive database access with R2DBC
- Redis integration for caching
- Kafka integration for event streaming
- Transaction management in reactive systems
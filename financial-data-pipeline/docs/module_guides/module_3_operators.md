# Module 3: Complex Operators

## Overview
This module explores advanced RxJava operators essential for building sophisticated financial algorithms. You'll learn to implement technical indicators, perform time-series analysis, and create custom operators for domain-specific requirements.

## Learning Objectives
- Master windowing and buffering for time-series data
- Implement technical indicators using RxJava operators
- Create custom operators for financial calculations
- Build complex event processing pipelines
- Optimize operator chains for performance

## Duration: 3-4 hours

## Prerequisites
- Completion of Modules 1 and 2
- Basic understanding of financial indicators (MA, EMA, MACD)
- Familiarity with time-series analysis concepts

## Key Concepts

### 1. Time-Based Operations
- **window()**: Group items into time windows
- **buffer()**: Collect items into lists
- **sample()**: Emit latest item periodically
- **throttle()**: Rate limiting
- **debounce()**: Delay until quiet period

### 2. Aggregation Operators
- **scan()**: Running accumulation
- **reduce()**: Final aggregation
- **groupBy()**: Group by key
- **distinct()**: Remove duplicates
- **distinctUntilChanged()**: Remove consecutive duplicates

### 3. Combination Operators
- **combineLatest()**: Latest from each source
- **withLatestFrom()**: Combine with latest from another
- **join()**: Time-based correlation
- **switchMap()**: Switch to new Observable

## Hands-On Exercises

### Exercise 3.1: Moving Averages and Technical Indicators

**Task**: Implement various moving averages for price analysis

```java
public class TechnicalIndicators {
    
    // Simple Moving Average (SMA)
    public Observable<BigDecimal> calculateSMA(Observable<MarketTick> ticks, int period) {
        return ticks
            .map(MarketTick::getPrice)
            .window(period, 1)  // Sliding window of 'period' items
            .flatMap(window -> 
                window.toList()
                    .map(prices -> {
                        if (prices.size() < period) {
                            return null;  // Not enough data yet
                        }
                        BigDecimal sum = prices.stream()
                            .reduce(BigDecimal.ZERO, BigDecimal::add);
                        return sum.divide(
                            BigDecimal.valueOf(period), 
                            RoundingMode.HALF_UP
                        );
                    })
            )
            .filter(Objects::nonNull);
    }
    
    // Exponential Moving Average (EMA)
    public Observable<BigDecimal> calculateEMA(Observable<MarketTick> ticks, int period) {
        BigDecimal multiplier = BigDecimal.valueOf(2.0 / (period + 1));
        
        return ticks
            .map(MarketTick::getPrice)
            .scan(new EMAAccumulator(period), (acc, price) -> {
                if (acc.count < period) {
                    // Build up initial SMA
                    acc.sum = acc.sum.add(price);
                    acc.count++;
                    if (acc.count == period) {
                        acc.ema = acc.sum.divide(
                            BigDecimal.valueOf(period), 
                            RoundingMode.HALF_UP
                        );
                    }
                } else {
                    // Calculate EMA
                    BigDecimal diff = price.subtract(acc.ema);
                    acc.ema = acc.ema.add(diff.multiply(multiplier));
                }
                return acc;
            })
            .filter(acc -> acc.ema != null)
            .map(acc -> acc.ema);
    }
    
    // MACD (Moving Average Convergence Divergence)
    public Observable<MACDValue> calculateMACD(Observable<MarketTick> ticks) {
        Observable<MarketTick> shared = ticks.share();
        
        Observable<BigDecimal> ema12 = calculateEMA(shared, 12);
        Observable<BigDecimal> ema26 = calculateEMA(shared, 26);
        
        Observable<BigDecimal> macdLine = Observable.combineLatest(
            ema12, ema26,
            (fast, slow) -> fast.subtract(slow)
        );
        
        Observable<BigDecimal> signalLine = macdLine
            .window(9, 1)
            .flatMap(window -> 
                window.toList()
                    .map(values -> {
                        if (values.isEmpty()) return null;
                        BigDecimal sum = values.stream()
                            .reduce(BigDecimal.ZERO, BigDecimal::add);
                        return sum.divide(
                            BigDecimal.valueOf(values.size()), 
                            RoundingMode.HALF_UP
                        );
                    })
            )
            .filter(Objects::nonNull);
        
        return Observable.combineLatest(
            macdLine, signalLine,
            (macd, signal) -> new MACDValue(macd, signal, macd.subtract(signal))
        );
    }
    
    // Bollinger Bands
    public Observable<BollingerBands> calculateBollingerBands(
            Observable<MarketTick> ticks, int period, double stdDevMultiplier) {
        
        return ticks
            .map(MarketTick::getPrice)
            .window(period, 1)
            .flatMap(window -> 
                window.toList()
                    .map(prices -> {
                        if (prices.size() < period) return null;
                        
                        // Calculate SMA
                        BigDecimal sum = prices.stream()
                            .reduce(BigDecimal.ZERO, BigDecimal::add);
                        BigDecimal sma = sum.divide(
                            BigDecimal.valueOf(period), 
                            RoundingMode.HALF_UP
                        );
                        
                        // Calculate standard deviation
                        double variance = prices.stream()
                            .mapToDouble(p -> {
                                double diff = p.subtract(sma).doubleValue();
                                return diff * diff;
                            })
                            .average()
                            .orElse(0.0);
                        
                        BigDecimal stdDev = BigDecimal.valueOf(Math.sqrt(variance));
                        BigDecimal bandWidth = stdDev.multiply(
                            BigDecimal.valueOf(stdDevMultiplier)
                        );
                        
                        return new BollingerBands(
                            sma.add(bandWidth),  // Upper band
                            sma,                 // Middle band (SMA)
                            sma.subtract(bandWidth)  // Lower band
                        );
                    })
            )
            .filter(Objects::nonNull);
    }
}
```

### Exercise 3.2: Volume-Weighted Average Price (VWAP)

**Task**: Calculate VWAP with cumulative updates

```java
public class VWAPCalculator {
    
    public Observable<VWAPData> calculateVWAP(Observable<MarketTick> ticks) {
        return ticks
            .scan(new VWAPAccumulator(), (acc, tick) -> {
                BigDecimal priceVolume = tick.getPrice()
                    .multiply(BigDecimal.valueOf(tick.getVolume()));
                    
                acc.cumulativePriceVolume = acc.cumulativePriceVolume.add(priceVolume);
                acc.cumulativeVolume = acc.cumulativeVolume + tick.getVolume();
                
                if (acc.cumulativeVolume > 0) {
                    acc.vwap = acc.cumulativePriceVolume.divide(
                        BigDecimal.valueOf(acc.cumulativeVolume),
                        RoundingMode.HALF_UP
                    );
                }
                
                acc.lastPrice = tick.getPrice();
                acc.tickCount++;
                
                return acc;
            })
            .map(acc -> new VWAPData(
                acc.vwap,
                acc.lastPrice,
                acc.cumulativeVolume,
                acc.tickCount
            ));
    }
    
    // VWAP with time-based reset (e.g., daily)
    public Observable<VWAPData> calculateDailyVWAP(Observable<MarketTick> ticks) {
        return ticks
            .window(1, TimeUnit.DAYS)  // New window each day
            .flatMap(dayWindow -> 
                calculateVWAP(dayWindow)
                    .takeLast(1)  // Final VWAP for the day
            );
    }
    
    // Anchored VWAP from specific time
    public Observable<VWAPData> calculateAnchoredVWAP(
            Observable<MarketTick> ticks, Instant anchorTime) {
        
        return ticks
            .skipWhile(tick -> tick.getTimestamp().isBefore(anchorTime))
            .compose(upstream -> calculateVWAP(upstream));
    }
}
```

### Exercise 3.3: Order Flow Analysis

**Task**: Analyze order flow patterns using complex operators

```java
public class OrderFlowAnalysis {
    
    // Detect unusual trading activity
    public Observable<TradingAnomaly> detectAnomalies(Observable<MarketTick> ticks) {
        // Calculate rolling statistics
        Observable<RollingStats> rollingStats = ticks
            .window(5, TimeUnit.MINUTES, 1, TimeUnit.MINUTES)
            .flatMap(window -> 
                window.toList()
                    .map(this::calculateStats)
            );
        
        // Detect volume spikes
        Observable<VolumeSpike> volumeSpikes = rollingStats
            .buffer(2, 1)  // Pairs of consecutive stats
            .filter(pair -> pair.size() == 2)
            .map(pair -> {
                RollingStats current = pair.get(1);
                RollingStats previous = pair.get(0);
                
                double volumeRatio = current.avgVolume / previous.avgVolume;
                if (volumeRatio > 3.0) {
                    return new VolumeSpike(
                        current.timestamp,
                        volumeRatio,
                        current.avgVolume
                    );
                }
                return null;
            })
            .filter(Objects::nonNull);
        
        // Detect price movements
        Observable<PriceMovement> priceMovements = ticks
            .map(MarketTick::getPrice)
            .distinctUntilChanged()
            .buffer(10, 1)
            .map(prices -> {
                if (prices.size() < 10) return null;
                
                BigDecimal first = prices.get(0);
                BigDecimal last = prices.get(prices.size() - 1);
                BigDecimal change = last.subtract(first)
                    .divide(first, RoundingMode.HALF_UP)
                    .multiply(BigDecimal.valueOf(100));
                
                if (change.abs().compareTo(BigDecimal.valueOf(2)) > 0) {
                    return new PriceMovement(
                        Instant.now(),
                        first,
                        last,
                        change
                    );
                }
                return null;
            })
            .filter(Objects::nonNull);
        
        // Combine different anomaly types
        return Observable.merge(
            volumeSpikes.map(spike -> new TradingAnomaly("VOLUME_SPIKE", spike)),
            priceMovements.map(move -> new TradingAnomaly("PRICE_MOVEMENT", move))
        );
    }
    
    // Order book imbalance
    public Observable<OrderBookImbalance> calculateImbalance(
            Observable<OrderBookUpdate> updates) {
        
        return updates
            .scan(new OrderBook(), (book, update) -> {
                book.applyUpdate(update);
                return book;
            })
            .map(book -> {
                BigDecimal bidVolume = book.getTotalBidVolume();
                BigDecimal askVolume = book.getTotalAskVolume();
                BigDecimal totalVolume = bidVolume.add(askVolume);
                
                if (totalVolume.compareTo(BigDecimal.ZERO) == 0) {
                    return new OrderBookImbalance(0.5, "NEUTRAL");
                }
                
                double imbalanceRatio = bidVolume.divide(
                    totalVolume, 
                    RoundingMode.HALF_UP
                ).doubleValue();
                
                String pressure;
                if (imbalanceRatio > 0.65) {
                    pressure = "STRONG_BUY";
                } else if (imbalanceRatio > 0.55) {
                    pressure = "BUY";
                } else if (imbalanceRatio < 0.35) {
                    pressure = "STRONG_SELL";
                } else if (imbalanceRatio < 0.45) {
                    pressure = "SELL";
                } else {
                    pressure = "NEUTRAL";
                }
                
                return new OrderBookImbalance(imbalanceRatio, pressure);
            });
    }
}
```

### Exercise 3.4: Custom Operators

**Task**: Create custom operators for financial domain

```java
public class CustomFinancialOperators {
    
    // Custom operator for price percentage change
    public static ObservableTransformer<MarketTick, PriceChange> priceChangePercent() {
        return upstream -> upstream
            .scan(new PriceChangeAccumulator(), (acc, tick) -> {
                if (acc.previousPrice != null) {
                    BigDecimal change = tick.getPrice()
                        .subtract(acc.previousPrice)
                        .divide(acc.previousPrice, RoundingMode.HALF_UP)
                        .multiply(BigDecimal.valueOf(100));
                    
                    acc.currentChange = new PriceChange(
                        tick.getSymbol(),
                        acc.previousPrice,
                        tick.getPrice(),
                        change,
                        tick.getTimestamp()
                    );
                }
                acc.previousPrice = tick.getPrice();
                return acc;
            })
            .map(acc -> acc.currentChange)
            .filter(Objects::nonNull);
    }
    
    // Custom operator for trade signals
    public static ObservableTransformer<MACDValue, TradeSignal> macdSignals() {
        return upstream -> upstream
            .buffer(2, 1)
            .filter(buffer -> buffer.size() == 2)
            .map(buffer -> {
                MACDValue previous = buffer.get(0);
                MACDValue current = buffer.get(1);
                
                // Detect crossovers
                boolean wasAbove = previous.getMacd()
                    .compareTo(previous.getSignal()) > 0;
                boolean isAbove = current.getMacd()
                    .compareTo(current.getSignal()) > 0;
                
                if (!wasAbove && isAbove) {
                    return new TradeSignal(
                        SignalType.BUY,
                        "MACD bullish crossover",
                        Instant.now()
                    );
                } else if (wasAbove && !isAbove) {
                    return new TradeSignal(
                        SignalType.SELL,
                        "MACD bearish crossover",
                        Instant.now()
                    );
                }
                return null;
            })
            .filter(Objects::nonNull);
    }
    
    // Operator for support/resistance levels
    public static ObservableTransformer<MarketTick, SupportResistance> 
            supportResistanceLevels(int lookbackPeriod) {
        
        return upstream -> upstream
            .map(MarketTick::getPrice)
            .window(lookbackPeriod, 1)
            .flatMap(window -> 
                window.toList()
                    .map(prices -> {
                        if (prices.size() < lookbackPeriod) return null;
                        
                        BigDecimal max = prices.stream()
                            .max(BigDecimal::compareTo)
                            .orElse(BigDecimal.ZERO);
                        
                        BigDecimal min = prices.stream()
                            .min(BigDecimal::compareTo)
                            .orElse(BigDecimal.ZERO);
                        
                        // Find local peaks and troughs
                        List<BigDecimal> peaks = findLocalExtremes(prices, true);
                        List<BigDecimal> troughs = findLocalExtremes(prices, false);
                        
                        return new SupportResistance(
                            max,  // Resistance
                            min,  // Support
                            peaks,
                            troughs
                        );
                    })
            )
            .filter(Objects::nonNull);
    }
}
```

### Exercise 3.5: Complex Event Processing

**Task**: Build event correlation and pattern detection

```java
public class ComplexEventProcessor {
    
    // Detect chart patterns (e.g., double top)
    public Observable<ChartPattern> detectPatterns(Observable<MarketTick> ticks) {
        return ticks
            .window(100)  // Look at last 100 ticks
            .flatMap(window -> 
                window.toList()
                    .map(tickList -> {
                        List<PricePeak> peaks = findPeaks(tickList);
                        
                        // Double top pattern
                        if (peaks.size() >= 2) {
                            PricePeak peak1 = peaks.get(peaks.size() - 2);
                            PricePeak peak2 = peaks.get(peaks.size() - 1);
                            
                            BigDecimal priceDiff = peak1.price
                                .subtract(peak2.price).abs();
                            BigDecimal avgPrice = peak1.price
                                .add(peak2.price)
                                .divide(BigDecimal.valueOf(2));
                            
                            // Peaks should be similar height (within 2%)
                            if (priceDiff.divide(avgPrice, RoundingMode.HALF_UP)
                                    .compareTo(BigDecimal.valueOf(0.02)) < 0) {
                                
                                return new ChartPattern(
                                    "DOUBLE_TOP",
                                    peak1.timestamp,
                                    peak2.timestamp,
                                    avgPrice
                                );
                            }
                        }
                        return null;
                    })
            )
            .filter(Objects::nonNull);
    }
    
    // Correlate events across multiple streams
    public Observable<CorrelatedEvent> correlateEvents(
            Observable<MarketTick> priceTicks,
            Observable<NewsEvent> newsEvents,
            Observable<VolumeAlert> volumeAlerts) {
        
        // Join streams within time windows
        return priceTicks
            .join(
                newsEvents,
                price -> Observable.timer(1, TimeUnit.MINUTES),
                news -> Observable.timer(1, TimeUnit.MINUTES),
                (price, news) -> new PriceNewsCorrelation(price, news)
            )
            .withLatestFrom(
                volumeAlerts,
                (priceNews, volume) -> new CorrelatedEvent(
                    priceNews.price,
                    priceNews.news,
                    volume,
                    calculateCorrelationScore(priceNews, volume)
                )
            )
            .filter(event -> event.correlationScore > 0.7);
    }
    
    // State machine for trade lifecycle
    public Observable<TradeState> tradeLifecycle(
            Observable<TradeEvent> events, String tradeId) {
        
        return events
            .filter(event -> event.getTradeId().equals(tradeId))
            .scan(TradeState.PENDING, (state, event) -> {
                switch (state) {
                    case PENDING:
                        if (event.getType() == EventType.SUBMITTED) {
                            return TradeState.SUBMITTED;
                        }
                        break;
                    case SUBMITTED:
                        if (event.getType() == EventType.ACKNOWLEDGED) {
                            return TradeState.ACTIVE;
                        } else if (event.getType() == EventType.REJECTED) {
                            return TradeState.REJECTED;
                        }
                        break;
                    case ACTIVE:
                        if (event.getType() == EventType.FILLED) {
                            return TradeState.FILLED;
                        } else if (event.getType() == EventType.CANCELLED) {
                            return TradeState.CANCELLED;
                        }
                        break;
                }
                return state;
            })
            .distinctUntilChanged();
    }
}
```

## Advanced Patterns

### 1. Operator Composition

```java
public class OperatorComposition {
    
    // Compose multiple operators into reusable transformer
    public static <T> ObservableTransformer<T, T> 
            rateLimit(long period, TimeUnit unit) {
        
        return upstream -> upstream
            .throttleFirst(period, unit)
            .onBackpressureLatest()
            .observeOn(Schedulers.computation());
    }
    
    // Domain-specific compositions
    public static ObservableTransformer<MarketTick, TradingSignal> 
            tradingStrategy() {
        
        return upstream -> {
            Observable<MarketTick> shared = upstream.share();
            
            Observable<BigDecimal> sma20 = shared
                .compose(movingAverage(20));
            Observable<BigDecimal> sma50 = shared
                .compose(movingAverage(50));
            Observable<BollingerBands> bollinger = shared
                .compose(bollingerBands(20, 2));
            
            return Observable.combineLatest(
                shared, sma20, sma50, bollinger,
                (tick, fast, slow, bands) -> 
                    generateSignal(tick, fast, slow, bands)
            );
        };
    }
}
```

### 2. Performance Optimization

```java
public class OperatorOptimization {
    
    // Optimize operator chains
    public Observable<ProcessedData> optimizedPipeline(Observable<RawData> source) {
        return source
            .filter(this::isValid)          // Filter early
            .distinctUntilChanged()         // Remove duplicates
            .observeOn(Schedulers.computation(), false, 128)  // Small buffer
            .map(this::enrichData)          // Parallel processing
            .window(100, TimeUnit.MILLISECONDS)  // Batch for efficiency
            .flatMap(window -> 
                window.toList()
                    .map(this::batchProcess)
            )
            .share();  // Multicast to multiple subscribers
    }
}
```

## Best Practices

1. **Choose Appropriate Window/Buffer Size**
   - Consider memory constraints
   - Balance between accuracy and performance
   - Use time-based windows for real-time data

2. **Handle Empty Windows**
   - Always check for null/empty collections
   - Provide sensible defaults
   - Use `.filter()` to skip invalid results

3. **Optimize Operator Chains**
   - Filter early to reduce downstream processing
   - Use `share()` for multiple subscribers
   - Consider custom operators for complex logic

4. **Test Edge Cases**
   - Empty streams
   - Single-item streams
   - Rapid value changes
   - Time boundary conditions

## Troubleshooting

### Common Issues

1. **Window Boundary Issues**
   ```java
   // Problem: Missing data at boundaries
   .window(10)  // Might miss last items
   
   // Solution: Use count-based with skip
   .window(10, 1)  // Sliding window
   ```

2. **Accumulator State Corruption**
   ```java
   // Problem: Shared mutable state
   .scan(sharedAccumulator, ...)  // BAD!
   
   // Solution: Create new accumulator
   .scan(new Accumulator(), ...)  // Good
   ```

3. **Performance with Large Windows**
   ```java
   // Problem: Storing too much data
   .window(10000)
   .flatMap(w -> w.toList())  // OOM risk
   
   // Solution: Use incremental processing
   .scan(new IncrementalStats(), ...)
   ```

## Assignment

Build a comprehensive trading analytics system that:
1. Calculates multiple technical indicators (SMA, EMA, MACD, RSI)
2. Detects chart patterns (double top/bottom, triangles)
3. Generates trading signals based on indicator combinations
4. Implements custom operators for domain logic
5. Optimizes performance for real-time processing
6. Includes comprehensive error handling

## Next Module Preview

In Module 4, you'll learn:
- Building reactive REST APIs with Spring WebFlux
- Implementing gRPC services with streaming
- Converting between RxJava and Project Reactor
- API versioning and compatibility
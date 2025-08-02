package com.pipeline.models;

import lombok.*;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Represents a trading session with multiple orders and positions.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class TradingSession {
    
    @Builder.Default
    private UUID sessionId = UUID.randomUUID();
    
    private String accountId;
    private Instant startTime;
    private Instant endTime;
    
    @Builder.Default
    private SessionStatus status = SessionStatus.ACTIVE;
    
    private List<Order> orders;
    private List<Position> positions;
    
    private BigDecimal totalPnL;
    private BigDecimal realizedPnL;
    private BigDecimal unrealizedPnL;
    
    @Builder.Default
    private Long totalTrades = 0L;
    
    @Builder.Default
    private Long successfulTrades = 0L;
    
    public enum SessionStatus {
        PENDING, ACTIVE, PAUSED, CLOSED
    }
    
    /**
     * Calculate win rate for the session
     */
    public double getWinRate() {
        if (totalTrades == null || totalTrades == 0) {
            return 0.0;
        }
        return (successfulTrades.doubleValue() / totalTrades) * 100;
    }
    
    /**
     * Check if session is currently active
     */
    public boolean isActive() {
        return status == SessionStatus.ACTIVE;
    }
}

/**
 * Represents a trading order.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
class Order {
    @Builder.Default
    private UUID orderId = UUID.randomUUID();
    
    private String symbol;
    private OrderType type;
    private OrderSide side;
    private BigDecimal quantity;
    private BigDecimal price;
    
    @Builder.Default
    private OrderStatus status = OrderStatus.PENDING;
    
    @Builder.Default
    private Instant createdAt = Instant.now();
    
    private Instant executedAt;
    private BigDecimal executionPrice;
    
    public enum OrderType {
        MARKET, LIMIT, STOP, STOP_LIMIT
    }
    
    public enum OrderSide {
        BUY, SELL
    }
    
    public enum OrderStatus {
        PENDING, SUBMITTED, FILLED, PARTIALLY_FILLED, CANCELLED, REJECTED
    }
}

/**
 * Represents a trading position.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
class Position {
    private String symbol;
    private BigDecimal quantity;
    private BigDecimal averagePrice;
    private BigDecimal currentPrice;
    private BigDecimal realizedPnL;
    
    /**
     * Calculate unrealized P&L
     */
    public BigDecimal getUnrealizedPnL() {
        if (currentPrice == null || averagePrice == null || quantity == null) {
            return BigDecimal.ZERO;
        }
        return currentPrice.subtract(averagePrice).multiply(quantity);
    }
    
    /**
     * Calculate total P&L (realized + unrealized)
     */
    public BigDecimal getTotalPnL() {
        BigDecimal unrealized = getUnrealizedPnL();
        BigDecimal realized = realizedPnL != null ? realizedPnL : BigDecimal.ZERO;
        return realized.add(unrealized);
    }
}
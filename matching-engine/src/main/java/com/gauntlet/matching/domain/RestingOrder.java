package com.gauntlet.matching.domain;

import com.gauntlet.common.events.Side;

import java.math.BigDecimal;

/**
 * A live order resting in the book, carrying its remaining (not-yet-filled) quantity.
 * Mutable on purpose: only ever touched by the single matcher thread that owns the book.
 */
public final class RestingOrder {

    private final String orderId;
    private final String botId;
    private final Side side;
    private final BigDecimal price;
    private long remainingQty;

    public RestingOrder(String orderId, String botId, Side side, BigDecimal price, long remainingQty) {
        this.orderId = orderId;
        this.botId = botId;
        this.side = side;
        this.price = price;
        this.remainingQty = remainingQty;
    }

    public String orderId() {
        return orderId;
    }

    public String botId() {
        return botId;
    }

    public Side side() {
        return side;
    }

    public BigDecimal price() {
        return price;
    }

    public long remainingQty() {
        return remainingQty;
    }

    public void reduce(long qty) {
        this.remainingQty -= qty;
    }
}

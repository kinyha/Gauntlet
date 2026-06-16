package com.gauntlet.bots.strategy;

import com.gauntlet.common.events.Order;
import com.gauntlet.common.events.OrderType;
import com.gauntlet.common.events.Side;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.UUID;

public abstract class AbstractStrategy implements Strategy {

    protected static final BigDecimal MARKETABLE_OFFSET = new BigDecimal("0.50");

    private final String botId;
    protected final String instrument;
    protected final long qty;

    protected AbstractStrategy(String botId, String instrument, long qty) {
        this.botId = botId;
        this.instrument = instrument;
        this.qty = qty;
    }

    @Override
    public String botId() {
        return botId;
    }

    protected Order limit(Side side, BigDecimal price) {
        return new Order(
                UUID.randomUUID().toString(),
                botId,
                instrument,
                side,
                OrderType.LIMIT,
                price.setScale(2, RoundingMode.HALF_UP),
                qty,
                System.currentTimeMillis());
    }
}

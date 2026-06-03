package com.gauntlet.bots.strategy;

import com.gauntlet.common.events.Order;
import com.gauntlet.common.events.Quote;
import com.gauntlet.common.events.Side;

import java.math.BigDecimal;
import java.util.Optional;

/**
 * Momentum: buy when the price ticks up, sell when it ticks down.
 * Prices aggressively (marketable) so it takes liquidity and generates trades.
 */
public class MomentumStrategy extends AbstractStrategy {

    private BigDecimal lastPrice;

    public MomentumStrategy(String instrument, long qty) {
        super("momentum", instrument, qty);
    }

    @Override
    public Optional<Order> onQuote(Quote quote) {
        BigDecimal price = quote.price();
        BigDecimal prev = lastPrice;
        lastPrice = price;
        if (prev == null) {
            return Optional.empty();
        }
        int cmp = price.compareTo(prev);
        if (cmp > 0) {
            return Optional.of(limit(Side.BUY, price.add(MARKETABLE_OFFSET)));
        }
        if (cmp < 0) {
            return Optional.of(limit(Side.SELL, price.subtract(MARKETABLE_OFFSET)));
        }
        return Optional.empty();
    }
}

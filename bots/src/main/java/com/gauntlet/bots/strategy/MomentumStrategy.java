package com.gauntlet.bots.strategy;

import com.gauntlet.common.events.Order;
import com.gauntlet.common.events.Quote;
import com.gauntlet.common.events.Side;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.Optional;

/**
 * Momentum: buy when the price ticks up, sell when it ticks down.
 * Prices aggressively (marketable) so it takes liquidity and generates trades.
 */
@Component
public class MomentumStrategy extends AbstractStrategy {

    private BigDecimal lastPrice;

    public MomentumStrategy(@Value("${gauntlet.bots.instrument:GLT}") String instrument,
                            @Value("${gauntlet.bots.qty:5}") long qty) {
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

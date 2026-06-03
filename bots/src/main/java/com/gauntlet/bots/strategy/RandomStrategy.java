package com.gauntlet.bots.strategy;

import com.gauntlet.common.events.Order;
import com.gauntlet.common.events.Quote;
import com.gauntlet.common.events.Side;

import java.math.BigDecimal;
import java.util.Optional;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Random market maker: posts passive limit orders on a random side, priced away from
 * the mid, providing the resting liquidity (book depth) that the other bots trade into.
 */
public class RandomStrategy extends AbstractStrategy {

    public RandomStrategy(String instrument, long qty) {
        super("random", instrument, qty);
    }

    @Override
    public Optional<Order> onQuote(Quote quote) {
        ThreadLocalRandom rnd = ThreadLocalRandom.current();
        if (rnd.nextDouble() < 0.4) {
            return Optional.empty();
        }
        BigDecimal offset = BigDecimal.valueOf(rnd.nextDouble(0.05, 0.50));
        if (rnd.nextBoolean()) {
            // passive bid below the mid
            return Optional.of(limit(Side.BUY, quote.price().subtract(offset)));
        }
        // passive ask above the mid
        return Optional.of(limit(Side.SELL, quote.price().add(offset)));
    }
}

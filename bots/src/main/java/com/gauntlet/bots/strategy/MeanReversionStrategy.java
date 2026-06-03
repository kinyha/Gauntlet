package com.gauntlet.bots.strategy;

import com.gauntlet.common.events.Order;
import com.gauntlet.common.events.Quote;
import com.gauntlet.common.events.Side;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Optional;

/**
 * Mean reversion: when price strays far above its moving average, sell (expecting a
 * pull-back); when far below, buy. Prices marketably so it crosses the resting book.
 */
@Component
public class MeanReversionStrategy extends AbstractStrategy {

    private final int window;
    private final BigDecimal band;
    private final Deque<BigDecimal> prices = new ArrayDeque<>();
    private BigDecimal sum = BigDecimal.ZERO;

    public MeanReversionStrategy(@Value("${gauntlet.bots.instrument:GLT}") String instrument,
                                 @Value("${gauntlet.bots.qty:5}") long qty,
                                 @Value("${gauntlet.bots.mean-reversion.window:20}") int window,
                                 @Value("${gauntlet.bots.mean-reversion.band:0.75}") BigDecimal band) {
        super("mean-reversion", instrument, qty);
        this.window = window;
        this.band = band;
    }

    @Override
    public Optional<Order> onQuote(Quote quote) {
        BigDecimal price = quote.price();
        prices.addLast(price);
        sum = sum.add(price);
        if (prices.size() > window) {
            sum = sum.subtract(prices.removeFirst());
        }
        if (prices.size() < window) {
            return Optional.empty();
        }
        BigDecimal avg = sum.divide(BigDecimal.valueOf(prices.size()), 4, java.math.RoundingMode.HALF_UP);
        if (price.subtract(avg).compareTo(band) > 0) {
            return Optional.of(limit(Side.SELL, price.subtract(MARKETABLE_OFFSET)));
        }
        if (avg.subtract(price).compareTo(band) > 0) {
            return Optional.of(limit(Side.BUY, price.add(MARKETABLE_OFFSET)));
        }
        return Optional.empty();
    }
}

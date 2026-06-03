package com.gauntlet.marketfeed;

import com.gauntlet.common.Topics;
import com.gauntlet.common.events.Quote;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Generates a synthetic quote stream via a bounded random walk and publishes
 * each tick to the {@code market-data} topic, keyed by instrument.
 */
@Component
public class QuoteGenerator {

    private static final Logger log = LoggerFactory.getLogger(QuoteGenerator.class);

    private final KafkaTemplate<String, Object> kafka;
    private final FeedProperties props;

    private BigDecimal lastPrice;

    public QuoteGenerator(KafkaTemplate<String, Object> kafka, FeedProperties props) {
        this.kafka = kafka;
        this.props = props;
        this.lastPrice = props.basePrice();
    }

    @Scheduled(fixedRateString = "${gauntlet.feed.interval-ms}")
    public void tick() {
        // Random walk: nudge the price by +/- volatility, pulled gently toward base price.
        double drift = (props.basePrice().doubleValue() - lastPrice.doubleValue()) * 0.01;
        double step = ThreadLocalRandom.current().nextDouble(-props.volatility(), props.volatility());
        BigDecimal next = lastPrice.add(BigDecimal.valueOf(drift + step))
                .setScale(2, RoundingMode.HALF_UP);
        if (next.signum() <= 0) {
            next = props.basePrice();
        }
        lastPrice = next;

        Quote quote = new Quote(props.instrument(), next, System.currentTimeMillis());
        kafka.send(Topics.MARKET_DATA, quote.instrument(), quote);
        log.debug("published quote {}", quote);
    }
}

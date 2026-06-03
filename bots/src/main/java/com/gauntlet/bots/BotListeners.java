package com.gauntlet.bots;

import com.gauntlet.bots.strategy.MeanReversionStrategy;
import com.gauntlet.bots.strategy.MomentumStrategy;
import com.gauntlet.bots.strategy.RandomStrategy;
import com.gauntlet.bots.strategy.Strategy;
import com.gauntlet.common.Topics;
import com.gauntlet.common.events.Order;
import com.gauntlet.common.events.Quote;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * Each bot subscribes to {@code market-data} in its OWN consumer group, so every bot
 * receives every quote (fan-out). Orders are published to {@code orders} keyed by
 * instrument, guaranteeing per-instrument ordering at the matching engine.
 */
@Component
public class BotListeners {

    private static final Logger log = LoggerFactory.getLogger(BotListeners.class);

    private final KafkaTemplate<String, Object> kafka;
    private final MomentumStrategy momentum;
    private final MeanReversionStrategy meanReversion;
    private final RandomStrategy random;

    public BotListeners(KafkaTemplate<String, Object> kafka,
                        MomentumStrategy momentum,
                        MeanReversionStrategy meanReversion,
                        RandomStrategy random) {
        this.kafka = kafka;
        this.momentum = momentum;
        this.meanReversion = meanReversion;
        this.random = random;
    }

    @KafkaListener(topics = Topics.MARKET_DATA, groupId = "bot-momentum")
    public void momentum(Quote quote) {
        trade(momentum, quote);
    }

    @KafkaListener(topics = Topics.MARKET_DATA, groupId = "bot-mean-reversion")
    public void meanReversion(Quote quote) {
        trade(meanReversion, quote);
    }

    @KafkaListener(topics = Topics.MARKET_DATA, groupId = "bot-random")
    public void random(Quote quote) {
        trade(random, quote);
    }

    private void trade(Strategy strategy, Quote quote) {
        strategy.onQuote(quote).ifPresent(order -> {
            kafka.send(Topics.ORDERS, order.instrument(), order);
            log.debug("{} -> {} {} @ {}", strategy.botId(), order.side(), order.qty(), order.price());
        });
    }
}

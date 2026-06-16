package com.gauntlet.matching.engine;

import com.gauntlet.matching.domain.OrderBook;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Wires the order book and the single-writer matching strategy.
 *
 * <p>The book is mutated by exactly one thread (Kafka partition-per-instrument + listener
 * concurrency 1), so the strategy is lock-free.
 */
@Configuration
public class MatchingConfig {

    private static final Logger log = LoggerFactory.getLogger(MatchingConfig.class);

    @Bean
    public OrderBook orderBook(@Value("${gauntlet.matching.instrument:GLT}") String instrument) {
        return new OrderBook(instrument);
    }

    @Bean
    public MatchingStrategy matchingStrategy(OrderBook book) {
        MatchingStrategy strategy = new SingleWriterMatchingStrategy(book);
        log.info("matching strategy = {}", strategy.name());
        return strategy;
    }
}

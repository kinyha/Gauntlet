package com.gauntlet.matching.engine;

import com.gauntlet.matching.domain.OrderBook;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Wires the order book and selects the matching strategy at startup.
 *
 * <p>Switch via {@code gauntlet.matching.strategy} = {@code single-writer} (default) or
 * {@code locked}. The "locked" variant is the naive baseline kept for benchmarking the
 * cost of lock contention against the lock-free single-writer design.
 */
@Configuration
public class MatchingConfig {

    private static final Logger log = LoggerFactory.getLogger(MatchingConfig.class);

    @Bean
    public OrderBook orderBook(@Value("${gauntlet.matching.instrument:GLT}") String instrument) {
        return new OrderBook(instrument);
    }

    @Bean
    public MatchingStrategy matchingStrategy(OrderBook book,
                                             MeterRegistry registry,
                                             @Value("${gauntlet.matching.strategy:single-writer}") String strategy) {
        MatchingStrategy chosen = switch (strategy.toLowerCase()) {
            case "locked" -> new LockedMatchingStrategy(book, registry);
            case "single-writer" -> new SingleWriterMatchingStrategy(book);
            default -> throw new IllegalArgumentException(
                    "Unknown gauntlet.matching.strategy '" + strategy + "' (use single-writer|locked)");
        };
        log.info("matching strategy = {}", chosen.name());
        return chosen;
    }
}

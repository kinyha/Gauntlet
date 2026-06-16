package com.gauntlet.marketfeed;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.math.BigDecimal;

@ConfigurationProperties(prefix = "gauntlet.feed")
public record FeedProperties(
        String instrument,
        BigDecimal basePrice,
        double volatility,
        long intervalMs
) {
}

package com.gauntlet.bots.config;

import com.gauntlet.bots.strategy.MomentumStrategy;
import com.gauntlet.bots.strategy.RandomStrategy;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Builds the strategy beans from yml config ({@code gauntlet.bots.*}).
 */
@Configuration
public class BotsConfiguration {

    @Bean
    public MomentumStrategy momentum(@Value("${gauntlet.bots.instrument:GLT}") String instrument,
                                     @Value("${gauntlet.bots.qty:5}") long qty) {
        return new MomentumStrategy(instrument, qty);
    }

    @Bean
    public RandomStrategy random(@Value("${gauntlet.bots.instrument:GLT}") String instrument,
                                 @Value("${gauntlet.bots.qty:5}") long qty) {
        return new RandomStrategy(instrument, qty);
    }
}

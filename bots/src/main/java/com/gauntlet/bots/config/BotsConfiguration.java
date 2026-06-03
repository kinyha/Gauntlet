package com.gauntlet.bots.config;

import com.gauntlet.bots.strategy.MeanReversionStrategy;
import com.gauntlet.bots.strategy.MomentumStrategy;
import com.gauntlet.bots.strategy.RandomStrategy;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Builds the strategy beans from {@link BotConfigService}, so each bot's quantity and
 * tuning knobs come from the {@code bot_config} table (with yml fallbacks) rather than
 * being hard-wired at the strategy.
 */
@Configuration
public class BotsConfiguration {

    @Bean
    public MomentumStrategy momentum(BotConfigService config) {
        BotConfig c = config.forBot("momentum");
        return new MomentumStrategy(c.instrument(), c.qty());
    }

    @Bean
    public MeanReversionStrategy meanReversion(BotConfigService config) {
        BotConfig c = config.forBot("mean-reversion");
        return new MeanReversionStrategy(c.instrument(), c.qty(),
                c.intParam("window", 20), c.decimalParam("band", "0.75"));
    }

    @Bean
    public RandomStrategy random(BotConfigService config) {
        BotConfig c = config.forBot("random");
        return new RandomStrategy(c.instrument(), c.qty());
    }
}

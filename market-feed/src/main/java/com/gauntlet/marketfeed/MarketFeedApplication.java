package com.gauntlet.marketfeed;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
@EnableConfigurationProperties(FeedProperties.class)
public class MarketFeedApplication {

    public static void main(String[] args) {
        SpringApplication.run(MarketFeedApplication.class, args);
    }
}

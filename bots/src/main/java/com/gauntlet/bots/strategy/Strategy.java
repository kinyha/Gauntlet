package com.gauntlet.bots.strategy;

import com.gauntlet.common.events.Order;
import com.gauntlet.common.events.Quote;

import java.util.Optional;

public interface Strategy {

    String botId();

    Optional<Order> onQuote(Quote quote);
}

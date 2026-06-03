package com.gauntlet.bots.strategy;

import com.gauntlet.common.events.Order;
import com.gauntlet.common.events.Quote;

import java.util.Optional;

/** A trading strategy: turns an incoming quote into an optional order. */
public interface Strategy {

    String botId();

    Optional<Order> onQuote(Quote quote);
}

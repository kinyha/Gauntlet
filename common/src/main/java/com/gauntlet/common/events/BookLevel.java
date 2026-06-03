package com.gauntlet.common.events;

import java.math.BigDecimal;

/** Aggregated resting quantity at a single price level of the order book. */
public record BookLevel(
        BigDecimal price,
        long qty
) {
}

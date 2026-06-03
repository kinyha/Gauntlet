package com.gauntlet.common.events;

import java.math.BigDecimal;

/** A synthetic market quote published by the Market Feed. */
public record Quote(
        String instrument,
        BigDecimal price,
        long ts
) {
}

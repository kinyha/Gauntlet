package com.gauntlet.common.events;

import java.math.BigDecimal;

/** A trade produced when two opposing orders match. */
public record Execution(
        String execId,
        String instrument,
        BigDecimal price,
        long qty,
        String buyOrderId,
        String sellOrderId,
        String buyBotId,
        String sellBotId,
        long ts
) {
}

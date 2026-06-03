package com.gauntlet.common.events;

import java.math.BigDecimal;

/**
 * An order sent by a bot to the matching engine.
 *
 * @param price ignored for MARKET orders (may be null).
 */
public record Order(
        String orderId,
        String botId,
        String instrument,
        Side side,
        OrderType type,
        BigDecimal price,
        long qty,
        long ts
) {
}

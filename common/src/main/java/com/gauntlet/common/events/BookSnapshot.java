package com.gauntlet.common.events;

import java.util.List;

/**
 * An immutable snapshot of the top-N levels of the order book.
 * {@code version} increases monotonically so readers can detect staleness.
 * bids are ordered best (highest) first; asks are ordered best (lowest) first.
 */
public record BookSnapshot(
        String instrument,
        List<BookLevel> bids,
        List<BookLevel> asks,
        long version,
        long ts
) {
}

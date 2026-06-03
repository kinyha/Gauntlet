package com.gauntlet.common;

/**
 * Kafka topic names and shared constants used across all Gauntlet services.
 */
public final class Topics {

    /** Synthetic quotes: Market Feed -> bots. Fan-out (many consumers). */
    public static final String MARKET_DATA = "market-data";

    /** Orders: bots -> matching engine. Keyed by instrument for strict per-instrument ordering. */
    public static final String ORDERS = "orders";

    /** Executions (trades): matching engine -> dashboard / persistence. */
    public static final String EXECUTIONS = "executions";

    /** Order book snapshots/deltas: matching engine -> dashboard / bots. */
    public static final String BOOK_UPDATES = "book-updates";

    /** The single instrument traded in the MVP. */
    public static final String DEFAULT_INSTRUMENT = "GLT";

    private Topics() {
    }
}

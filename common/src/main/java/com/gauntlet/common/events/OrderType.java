package com.gauntlet.common.events;

/** Order type. LIMIT rests in the book; MARKET takes liquidity and cancels any remainder. */
public enum OrderType {
    LIMIT,
    MARKET
}

package com.gauntlet.bots.config;

import java.math.BigDecimal;
import java.util.Map;

/**
 * Resolved configuration for a single bot: identity + quantity from {@code bot_config},
 * plus strategy-specific knobs carried in {@code params} (the JSONB column). Falls back to
 * yml defaults when the row or a given key is absent.
 */
public record BotConfig(String botId, String strategy, String instrument, long qty, Map<String, String> params) {

    public int intParam(String key, int fallback) {
        String v = params.get(key);
        return v == null ? fallback : Integer.parseInt(v.trim());
    }

    public BigDecimal decimalParam(String key, String fallback) {
        String v = params.get(key);
        return new BigDecimal((v == null ? fallback : v).trim());
    }
}

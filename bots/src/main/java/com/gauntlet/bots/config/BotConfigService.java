package com.gauntlet.bots.config;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Loads per-bot strategy configuration from the Postgres {@code bot_config} table at startup.
 *
 * <p>Read-only: the schema/migrations are owned by the dashboard module. If the table or the
 * database is unavailable, the service degrades gracefully to yml defaults so the bots still
 * start and trade.
 */
@Service
public class BotConfigService {

    private static final Logger log = LoggerFactory.getLogger(BotConfigService.class);

    private final String instrument;
    private final long defaultQty;
    private final Map<String, BotConfig> byBotId;

    public BotConfigService(@Value("${gauntlet.bots.instrument:GLT}") String instrument,
                            @Value("${gauntlet.bots.qty:5}") long defaultQty,
                            ObjectProvider<JdbcTemplate> jdbc) {
        this.instrument = instrument;
        this.defaultQty = defaultQty;
        this.byBotId = load(jdbc.getIfAvailable());
    }

    private Map<String, BotConfig> load(JdbcTemplate jdbc) {
        if (jdbc == null) {
            log.info("no datasource available; bots use yml defaults");
            return Map.of();
        }
        ObjectMapper mapper = new ObjectMapper();
        try {
            List<Map<String, Object>> rows = jdbc.queryForList(
                    "SELECT bot_id, strategy, qty, params FROM bot_config WHERE enabled = true");
            Map<String, BotConfig> result = new HashMap<>();
            for (Map<String, Object> row : rows) {
                String botId = (String) row.get("bot_id");
                Map<String, String> params = parseParams(mapper, String.valueOf(row.get("params")));
                result.put(botId, new BotConfig(
                        botId,
                        (String) row.get("strategy"),
                        instrument,
                        ((Number) row.get("qty")).longValue(),
                        params));
            }
            log.info("loaded {} bot config(s) from Postgres", result.size());
            return result;
        } catch (Exception e) {
            log.warn("could not load bot_config from Postgres ({}); using yml defaults", e.toString());
            return Map.of();
        }
    }

    private static Map<String, String> parseParams(ObjectMapper mapper, String json) {
        if (json == null || json.isBlank() || "null".equals(json)) {
            return Map.of();
        }
        try {
            Map<String, Object> raw = mapper.readValue(json, new TypeReference<>() { });
            Map<String, String> out = new HashMap<>();
            raw.forEach((k, v) -> out.put(k, String.valueOf(v)));
            return out;
        } catch (Exception e) {
            log.warn("could not parse params json '{}': {}", json, e.toString());
            return Map.of();
        }
    }

    /** Config for the given bot, or yml-default config if it has no enabled row. */
    public BotConfig forBot(String botId) {
        return byBotId.getOrDefault(botId,
                new BotConfig(botId, botId, instrument, defaultQty, Map.of()));
    }
}

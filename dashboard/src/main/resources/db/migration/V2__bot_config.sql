-- Strategy configuration for bots. The bots service reads this at startup (read-only);
-- params is JSONB so each strategy can carry its own tuning knobs without schema changes.
CREATE TABLE IF NOT EXISTS bot_config (
    bot_id     VARCHAR(64) PRIMARY KEY,
    strategy   VARCHAR(32)  NOT NULL,
    qty        BIGINT       NOT NULL DEFAULT 5,
    params     JSONB        NOT NULL DEFAULT '{}'::jsonb,
    enabled    BOOLEAN      NOT NULL DEFAULT TRUE,
    updated_at TIMESTAMP    NOT NULL DEFAULT now()
);

INSERT INTO bot_config (bot_id, strategy, qty, params) VALUES
    ('momentum',       'momentum',       5, '{}'::jsonb),
    ('mean-reversion', 'mean-reversion', 5, '{"window": "20", "band": "0.75"}'::jsonb),
    ('random',         'random',         5, '{}'::jsonb)
ON CONFLICT (bot_id) DO NOTHING;

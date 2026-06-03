CREATE TABLE IF NOT EXISTS executions (
    exec_id       VARCHAR(64) PRIMARY KEY,
    instrument    VARCHAR(16)    NOT NULL,
    price         NUMERIC(18, 4) NOT NULL,
    qty           BIGINT         NOT NULL,
    buy_order_id  VARCHAR(64)    NOT NULL,
    sell_order_id VARCHAR(64)    NOT NULL,
    buy_bot_id    VARCHAR(64)    NOT NULL,
    sell_bot_id   VARCHAR(64)    NOT NULL,
    ts            TIMESTAMP      NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_executions_instrument_ts ON executions (instrument, ts);
CREATE INDEX IF NOT EXISTS idx_executions_buy_bot ON executions (buy_bot_id);
CREATE INDEX IF NOT EXISTS idx_executions_sell_bot ON executions (sell_bot_id);

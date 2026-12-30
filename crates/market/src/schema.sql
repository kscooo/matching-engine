CREATE TABLE IF NOT EXISTS market_offsets (
    topic text NOT NULL, partition integer NOT NULL, next_offset bigint NOT NULL,
    PRIMARY KEY(topic, partition)
);
CREATE TABLE IF NOT EXISTS market_cursor (
    topic text NOT NULL, contract bigint NOT NULL, cursor_data text NOT NULL,
    PRIMARY KEY(topic, contract)
);
CREATE TABLE IF NOT EXISTS market_trades (
    topic text NOT NULL, contract bigint NOT NULL, seq bytea NOT NULL, data text NOT NULL,
    PRIMARY KEY(topic, contract, seq)
);
CREATE TABLE IF NOT EXISTS market_bars (
    topic text NOT NULL, partition integer NOT NULL, contract bigint NOT NULL,
    kind text NOT NULL, minute bigint NOT NULL, data text NOT NULL,
    first_offset bigint NOT NULL, closed boolean NOT NULL,
    PRIMARY KEY(topic, contract, kind, minute)
);
CREATE INDEX IF NOT EXISTS market_open ON market_bars(topic, partition, first_offset) WHERE NOT closed;

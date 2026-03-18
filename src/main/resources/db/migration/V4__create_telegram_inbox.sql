CREATE TABLE telegram_inbox (
                                id UUID PRIMARY KEY,
                                created_at TIMESTAMP NOT NULL DEFAULT NOW(),
                                topic VARCHAR(255) NOT NULL,
                                key VARCHAR(255) NOT NULL,
                                value TEXT NOT NULL,
                                processed BOOLEAN NOT NULL DEFAULT FALSE,
                                attempt INTEGER NOT NULL DEFAULT 1
);

CREATE UNIQUE INDEX telegram_inbox_key_value_idx
    ON telegram_inbox (key, value);

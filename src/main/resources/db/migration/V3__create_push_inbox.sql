CREATE TABLE push_inbox (
                            id UUID PRIMARY KEY,
                            created_at TIMESTAMP NOT NULL DEFAULT NOW(),
                            topic VARCHAR(255) NOT NULL,
                            key VARCHAR(255) NOT NULL,
                            value TEXT NOT NULL,
                            processed BOOLEAN NOT NULL DEFAULT FALSE,
                            attempt INTEGER NOT NULL DEFAULT 1
);

CREATE UNIQUE INDEX push_inbox_key_value_idx
    ON push_inbox (key, value);

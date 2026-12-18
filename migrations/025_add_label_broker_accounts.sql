-- The broker accounts a connection label was measured on, as the per-user
-- fingerprints of exchange_connections.broker_accounts. A deleted connection
-- leaves its snapshot rows under the label and takes its pin with it: without
-- this record, a new connection under the same label could measure another
-- account and append it to the first one's history.
--
-- Only erasing the user removes rows, by the cascade from users, as for the
-- snapshots.
--
-- On the production TS/Prisma schema Go migrations are skipped: apply this file
-- by hand, as was done for 015 and 020.
CREATE TABLE IF NOT EXISTS label_broker_accounts (
    user_uid   TEXT NOT NULL REFERENCES users (uid) ON UPDATE CASCADE ON DELETE CASCADE,
    exchange   TEXT NOT NULL,
    label      TEXT NOT NULL,
    accounts   TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (user_uid, exchange, label)
);

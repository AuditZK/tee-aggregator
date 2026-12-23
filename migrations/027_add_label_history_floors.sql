-- What a connection label remembers once its connection is deleted: the hash of
-- the credentials it was last connected with, and the first day a history
-- import may write under it. Without it, a label connected again over another
-- account would import that account's past next to the first one's history.
--
--   floor             first UTC day an import may write; NULL = no limit. Never
--                     moved back
--   credentials_hash  exchange_connections.credentials_hash of the last
--                     connection, proof that a new one opens the same account
--
-- Only erasing the user removes rows, by the cascade from users, as for the
-- snapshots.
--
-- On the production TS/Prisma schema Go migrations are skipped: apply this file
-- by hand, as was done for 025 and 026. It can be applied ahead of the binary;
-- without it no floor is set and everything else works.
CREATE TABLE IF NOT EXISTS label_history_floors (
    user_uid         TEXT NOT NULL REFERENCES users (uid) ON UPDATE CASCADE ON DELETE CASCADE,
    exchange         TEXT NOT NULL,
    label            TEXT NOT NULL,
    floor            DATE,
    credentials_hash TEXT,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (user_uid, exchange, label)
);

-- Connections made before this table would otherwise have nothing to prove
-- themselves with when they are deleted and connected again.
DO $$
DECLARE
    uid_col     TEXT := 'user_uid';
    hash_col    TEXT := 'credentials_hash';
    created_col TEXT := 'created_at';
BEGIN
    IF EXISTS (SELECT 1 FROM information_schema.columns
               WHERE table_schema = 'public' AND table_name = 'exchange_connections'
                 AND column_name = 'userUid') THEN
        uid_col := 'userUid';
        hash_col := 'credentialsHash';
        created_col := 'createdAt';
    END IF;
    EXECUTE format($q$
        INSERT INTO label_history_floors (user_uid, exchange, label, credentials_hash)
        SELECT DISTINCT ON (k.uid, k.exchange, k.label) k.uid, k.exchange, k.label, k.hash
        FROM (
            SELECT c.%1$I AS uid,
                   CASE LOWER(TRIM(c.exchange))
                       WHEN 'exness' THEN 'mt5'
                       WHEN 'binanceusdm' THEN 'binance_futures'
                       ELSE LOWER(TRIM(c.exchange)) END AS exchange,
                   TRIM(COALESCE(c.label, '')) AS label,
                   c.%2$I AS hash,
                   c.%3$I AS created
            FROM exchange_connections c
            JOIN users u ON u.uid = c.%1$I
            WHERE c.%2$I IS NOT NULL
        ) k
        ORDER BY k.uid, k.exchange, k.label, k.created DESC
        ON CONFLICT (user_uid, exchange, label) DO NOTHING
    $q$, uid_col, hash_col, created_col);
END $$;

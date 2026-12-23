-- Since when a label's broker accounts have been watched, and when they were
-- last read. Replacing an expired token means deleting the connection and
-- creating it again: with these dates the new one keeps the first one's start
-- when it reads the same accounts and comes soon enough after the last read.
--
-- On the production TS/Prisma schema Go migrations are skipped: apply this file
-- by hand, as was done for 025. It can be applied ahead of the binary.
ALTER TABLE label_broker_accounts
    ADD COLUMN IF NOT EXISTS watched_since TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS last_read_at  TIMESTAMPTZ;

-- A connection whose token already expired reads no statement and would never
-- record itself: its dates are taken from its row and its last snapshot.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM information_schema.columns
               WHERE table_schema = 'public' AND table_name = 'exchange_connections'
                 AND column_name = 'brokerAccounts') THEN
        INSERT INTO label_broker_accounts AS l (user_uid, exchange, label, accounts, watched_since, last_read_at)
        SELECT DISTINCT ON (c."userUid", LOWER(TRIM(c.exchange)), TRIM(c.label))
               c."userUid", LOWER(TRIM(c.exchange)), TRIM(c.label), c."brokerAccounts",
               c."createdAt" AT TIME ZONE 'UTC',
               GREATEST(c."createdAt", (
                   SELECT max(s.timestamp) FROM snapshot_data s
                   WHERE s."userUid" = c."userUid"
                     AND LOWER(TRIM(s.exchange)) = LOWER(TRIM(c.exchange))
                     AND TRIM(s.label) = TRIM(c.label))) AT TIME ZONE 'UTC'
        FROM exchange_connections c
        WHERE c."brokerAccounts" IS NOT NULL
        ORDER BY c."userUid", LOWER(TRIM(c.exchange)), TRIM(c.label), c."createdAt" DESC
        ON CONFLICT (user_uid, exchange, label) DO UPDATE
            SET watched_since = EXCLUDED.watched_since, last_read_at = EXCLUDED.last_read_at
            WHERE l.watched_since IS NULL AND l.accounts = EXCLUDED.accounts;
    END IF;
END $$;

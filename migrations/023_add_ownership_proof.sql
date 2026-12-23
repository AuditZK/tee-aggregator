-- When the holder of a wallet-address connection (Hyperliquid, Lighter,
-- Polymarket, predict.fun) last proved they control it, and how. Such a
-- connection is linked from a bare public address, so anyone can link a wallet
-- they do not own; a signed report counts its venue as proven only when every
-- connection of that venue in the report's scope carries a proof.
--
--   ownership_proved_at  when the proof was accepted; NULL = never proven, or
--                        the credentials changed since
--   ownership_method     wallet_signature: the tracked address signed
--                        master_signature: the master of a tracked sub-account signed
--                        derived_owner_signature: the first owner of a tracked
--                          Polymarket proxy, Safe or deposit wallet signed
--                        owner_signature: the on-chain owner of a tracked
--                          predict.fun smart account signed
--
-- Neither the signature, the signed message nor the signer address is stored:
-- the proof is checked once, inside the enclave, and only its outcome is kept.
-- Any write of new credentials on the row clears both columns.
--
-- On the production TS/Prisma schema Go migrations are skipped: apply it by
-- hand there as
--   ALTER TABLE exchange_connections ADD COLUMN IF NOT EXISTS "ownershipProvedAt" TIMESTAMPTZ;
--   ALTER TABLE exchange_connections ADD COLUMN IF NOT EXISTS "ownershipMethod" TEXT;
-- The repository detects the columns at first use; without them no proof can
-- be stored and every wallet venue reads as unproven.
ALTER TABLE exchange_connections
    ADD COLUMN IF NOT EXISTS ownership_proved_at TIMESTAMPTZ;
ALTER TABLE exchange_connections
    ADD COLUMN IF NOT EXISTS ownership_method TEXT;

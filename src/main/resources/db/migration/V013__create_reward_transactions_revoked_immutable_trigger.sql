CREATE OR REPLACE FUNCTION fn_reward_transactions_revoked_immutable()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    RAISE EXCEPTION
        'Cannot update a REVOKED transaction (transaction_id=%)',
        OLD.transaction_id
        USING ERRCODE = 'IDX01';
END;
$$;

DROP TRIGGER IF EXISTS trg_reward_transactions_revoked_immutable ON reward_transactions;
CREATE TRIGGER trg_reward_transactions_revoked_immutable
    BEFORE UPDATE
    ON reward_transactions
    FOR EACH ROW
    WHEN (
        (
            OLD.status = 'REVOKED'
            OR OLD.reward_batch_trx_status = 'REVOKED'
        )
        AND NEW.* IS DISTINCT FROM OLD.*
    )
    EXECUTE FUNCTION fn_reward_transactions_revoked_immutable();
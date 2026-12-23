ALTER TABLE reward_transactions
    ADD COLUMN partial_reversal_amount_cents BIGINT
    CHECK (partial_reversal_amount_cents > 0);

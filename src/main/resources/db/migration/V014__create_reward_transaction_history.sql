CREATE TABLE reward_transaction_history (
    id BIGSERIAL PRIMARY KEY,
    transaction_id TEXT NOT NULL,
    initiative_id TEXT NOT NULL,
    source_reward_batch_id TEXT,
    target_reward_batch_id TEXT,
    event_type VARCHAR(64) NOT NULL,
    previous_values JSONB NOT NULL DEFAULT '{}'::JSONB,
    new_values JSONB,
    event_timestamp TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    actor TEXT NOT NULL,
    operation_id TEXT NOT NULL,

    CONSTRAINT ck_reward_transaction_history_batch_reference
        CHECK (source_reward_batch_id IS NOT NULL OR target_reward_batch_id IS NOT NULL),
    CONSTRAINT ck_reward_transaction_history_previous_values_object
        CHECK (JSONB_TYPEOF(previous_values) = 'object'),
    CONSTRAINT ck_reward_transaction_history_new_values_object
        CHECK (JSONB_TYPEOF(new_values) = 'object'),
    CONSTRAINT ck_reward_transaction_history_has_changed_values
        CHECK (previous_values <> '{}'::JSONB OR new_values <> '{}'::JSONB)
);

CREATE INDEX idx_reward_transaction_history_transaction_time
    ON reward_transaction_history (transaction_id, event_timestamp DESC, id DESC);

CREATE INDEX idx_reward_transaction_history_source_batch_time
    ON reward_transaction_history (source_reward_batch_id, event_timestamp DESC)
    WHERE source_reward_batch_id IS NOT NULL;

CREATE INDEX idx_reward_transaction_history_target_batch_time
    ON reward_transaction_history (target_reward_batch_id, event_timestamp DESC)
    WHERE target_reward_batch_id IS NOT NULL;

CREATE INDEX idx_reward_transaction_history_operation
    ON reward_transaction_history (operation_id);

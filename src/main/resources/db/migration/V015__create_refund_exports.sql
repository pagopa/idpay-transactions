CREATE TABLE IF NOT EXISTS refund_exports (
    id TEXT PRIMARY KEY,
    status TEXT NOT NULL,
    file_name TEXT NOT NULL,
    creation_date TIMESTAMP NOT NULL,
    first_download_date TIMESTAMP,
    number_of_batches BIGINT NOT NULL,
    refund_amount_cents BIGINT NOT NULL,
    initiative_id TEXT NOT NULL,
    progressive INTEGER NOT NULL,
    operator_level TEXT,
    CONSTRAINT ck_refund_exports_operator_level
        CHECK (operator_level IS NULL OR operator_level IN ('L1', 'L2', 'L3')),
    CONSTRAINT ck_refund_exports_status
        CHECK (status IN ('NOT_DOWNLOADED', 'DOWNLOADED')),
    CONSTRAINT ck_refund_exports_number_of_batches_non_negative
        CHECK (number_of_batches >= 0),
    CONSTRAINT ck_refund_exports_progressive_non_negative
        CHECK (progressive >= 0)
);

CREATE INDEX IF NOT EXISTS idx_refund_exports_initiative_creation
    ON refund_exports (initiative_id, creation_date DESC);

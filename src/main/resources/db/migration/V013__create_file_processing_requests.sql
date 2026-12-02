CREATE TABLE IF NOT EXISTS file_processing_requests (
    id TEXT PRIMARY KEY,
    request_type TEXT NOT NULL,
    initiative_id TEXT NOT NULL,
    status TEXT NOT NULL,
    request_file_name TEXT NOT NULL,
    request_date TIMESTAMP NOT NULL,
    elaboration_date TIMESTAMP,
    merchant_id TEXT,
    business_name TEXT,
    requested_items_count BIGINT NOT NULL,
    processed_items_count BIGINT NOT NULL DEFAULT 0,
    operator_level TEXT,
    report_file_name TEXT,
    original_file_name TEXT,
    CONSTRAINT ck_file_request_requested_count_non_negative
        CHECK (requested_items_count >= 0),
    CONSTRAINT ck_file_request_processed_within_requested
        CHECK (
            processed_items_count >= 0
                AND processed_items_count <= requested_items_count
            )
);

CREATE INDEX IF NOT EXISTS idx_file_processing_requests_initiative_type_request
    ON file_processing_requests (initiative_id, request_type, request_date DESC);


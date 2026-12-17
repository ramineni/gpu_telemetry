-- The telemetry database. See docs/database.md for the reasoning behind
-- every column and key.

-- +goose Up

-- One row per GPU, identified by its UUID. This is the list the API shows.
CREATE TABLE gpus (
    uuid           text        PRIMARY KEY,
    gpu_index      smallint    NOT NULL,   -- slot on the host; "gpu_id" in the CSV
    device         text        NOT NULL,
    model_name     text        NOT NULL,
    hostname       text        NOT NULL,
    driver_version text,
    first_seen     timestamptz NOT NULL,
    last_seen      timestamptz NOT NULL    -- accurate to about a minute
);

-- One row per reading. The key serves the API's query (one GPU, a time range,
-- in time order) and discards a reading that is delivered twice.
CREATE TABLE telemetry (
    gpu_uuid    text             NOT NULL REFERENCES gpus (uuid),
    ts          timestamptz      NOT NULL,
    metric_name text             NOT NULL,
    value       double precision NOT NULL,
    namespace   text,
    pod         text,
    container   text,
    PRIMARY KEY (gpu_uuid, ts, metric_name)
) WITH (
    -- Readings are deleted by the hour once they expire. Clean up after them
    -- at 5% dead rows instead of the default 20%.
    autovacuum_vacuum_scale_factor = 0.05
);

-- +goose Down
DROP TABLE telemetry;
DROP TABLE gpus;

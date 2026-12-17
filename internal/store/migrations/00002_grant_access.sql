-- Gives each part of the pipeline only the rights it needs. See
-- docs/database.md, Access.
--
-- The roles are made outside this file, by whoever sets up the database (the
-- Helm chart does it when PostgreSQL first starts). A role that does not exist
-- is skipped, so a development database with a single user still migrates.
-- The names are part of the schema's contract; change them only together with
-- the chart.

-- +goose Up
-- +goose StatementBegin
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'telemetry_collector') THEN
        GRANT SELECT, INSERT, UPDATE ON gpus TO telemetry_collector;
        GRANT SELECT, INSERT ON telemetry TO telemetry_collector;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'telemetry_gateway') THEN
        GRANT SELECT ON gpus, telemetry TO telemetry_gateway;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'telemetry_retention') THEN
        GRANT SELECT ON gpus TO telemetry_retention;
        GRANT SELECT, DELETE ON telemetry TO telemetry_retention;
    END IF;
END
$$;
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
DO $$
DECLARE
    role text;
BEGIN
    FOREACH role IN ARRAY ARRAY['telemetry_collector', 'telemetry_gateway', 'telemetry_retention'] LOOP
        IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = role) THEN
            EXECUTE format('REVOKE ALL ON gpus, telemetry FROM %I', role);
        END IF;
    END LOOP;
END
$$;
-- +goose StatementEnd

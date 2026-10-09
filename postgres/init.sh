#!/bin/sh
# Runs once, when the PostgreSQL data directory is first created (docker-entrypoint-initdb.d).
# Creates the source table, a heartbeat table, a narrow replication role for Debezium and a
# publication of only the tables that are meant to be captured.
set -eu

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
  --set=cdc_user="$CDC_USER" --set=cdc_password="$CDC_PASSWORD" <<'SQL'
CREATE SCHEMA app;

-- The table being captured. Replace it with your own; keep a primary key that names the
-- business entity, because a delete event carries only the key.
CREATE TABLE app.orders (
    order_id     bigint        PRIMARY KEY,
    customer_id  bigint        NOT NULL,
    status       text          NOT NULL CHECK (status IN ('placed', 'paid', 'shipped', 'cancelled')),
    amount       numeric(12,2) NOT NULL CHECK (amount >= 0),
    updated_at   timestamptz   NOT NULL DEFAULT now()
);

-- updated_at moves on every change, so the warehouse can tell how fresh each row is.
CREATE FUNCTION app.touch_updated_at() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.updated_at := now();
    RETURN NEW;
END;
$$;

CREATE TRIGGER orders_touch_updated_at
    BEFORE UPDATE ON app.orders
    FOR EACH ROW EXECUTE FUNCTION app.touch_updated_at();

-- One row that Debezium updates on a timer (heartbeat.action.query). Lag measured against it
-- shows whether the connector keeps up; lag measured against a business table cannot tell a
-- quiet table from a stopped connector. The updates also keep the replication slot moving.
CREATE TABLE app.cdc_heartbeat (
    id          smallint    PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    beat_at     timestamptz NOT NULL DEFAULT now(),
    beat_count  bigint      NOT NULL DEFAULT 0
);
INSERT INTO app.cdc_heartbeat (id) VALUES (1);

-- Debezium connects as its own role: REPLICATION and read access, nothing else, plus the one
-- update the heartbeat needs.
SELECT format('CREATE ROLE %I WITH LOGIN REPLICATION PASSWORD %L', :'cdc_user', :'cdc_password') \gexec
GRANT USAGE ON SCHEMA app TO :"cdc_user";
GRANT SELECT ON app.orders, app.cdc_heartbeat TO :"cdc_user";
GRANT UPDATE ON app.cdc_heartbeat TO :"cdc_user";

-- Publish only the tables you mean to capture. The connector is told not to create its own.
CREATE PUBLICATION cdc_pub FOR TABLE app.orders, app.cdc_heartbeat;
SQL

-- A read-only role for de-tools' marimo (MARIMO_PG_SERVER, notebooks/marimo/postgres.py), as
-- apps/docker/README.md asks for on Azure. pg_read_all_data (Postgres 14+): SELECT on every table
-- and USAGE on every schema, in every database, including ones made later; nothing else.
-- Idempotent, like 01-de-apps.sql (db-init runs it on every `up`).
SELECT 'CREATE ROLE de_readonly LOGIN PASSWORD ''de_readonly'''
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'de_readonly')\gexec

GRANT pg_read_all_data TO de_readonly;

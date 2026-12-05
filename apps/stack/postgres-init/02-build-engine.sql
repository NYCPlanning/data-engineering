-- The build engine: a PostGIS database for loading recipes and running transforms, apart from
-- Dagster's and the catalog's. Idempotent, like 01-de-apps.sql (db-init runs it on every `up`).
SELECT 'CREATE ROLE de_build LOGIN PASSWORD ''de_build'''
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'de_build')\gexec

SELECT 'CREATE DATABASE de_build OWNER de_build'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'de_build')\gexec

-- Extensions need the superuser; builds then only create schemas and tables.
\connect de_build
CREATE EXTENSION IF NOT EXISTS postgis;

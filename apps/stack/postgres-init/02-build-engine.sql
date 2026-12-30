-- The build engine: a PostGIS database for loading recipes and running transforms, apart from
-- Dagster's and the catalog's. Idempotent, like 01-de-apps.sql (db-init runs it on every `up`).
SELECT 'CREATE ROLE de_build LOGIN PASSWORD ''de_build'''
WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'de_build')\gexec

-- The postgres_schemas asset (dcpy.gde.postgres_schemas) creates missing build databases, and
-- PostGIS in template1 means they start with it, as extensions need the superuser.
ALTER ROLE de_build CREATEDB;
\connect template1
CREATE EXTENSION IF NOT EXISTS postgis;
\connect postgres

SELECT 'CREATE DATABASE de_build OWNER de_build'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'de_build')\gexec

-- Extensions need the superuser; builds then only create schemas and tables.
\connect de_build
CREATE EXTENSION IF NOT EXISTS postgis;

-- template's build database, from dcpy/gde/postgres_schemas.yml: Dagster's build job and
-- template_build_in_runner.sh build template there. The postgres_schemas asset would create it
-- too; here so a build doesn't depend on that having run.
SELECT 'CREATE DATABASE template OWNER de_build'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'template')\gexec

\connect template
CREATE EXTENSION IF NOT EXISTS postgis;

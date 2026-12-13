#!/bin/sh
set -eu
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname il14 <<'SQL'
\getenv reader LAB_READ
CREATE ROLE il14_reader LOGIN PASSWORD :'reader';
GRANT CONNECT ON DATABASE il14 TO il14_reader;
GRANT USAGE ON SCHEMA public TO il14_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO il14_reader;
CREATE DATABASE airflow;
SQL

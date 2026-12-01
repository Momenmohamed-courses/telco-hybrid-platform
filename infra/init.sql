-- Runs once, on the first start of an empty database.
-- Tables are created later by the code that fills them.
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS analytics;
CREATE SCHEMA IF NOT EXISTS serving;

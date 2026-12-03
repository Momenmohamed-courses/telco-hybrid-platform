-- Runs once, on the first start of an empty database.
-- Tables are created later by the code that fills them.
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS analytics;
CREATE SCHEMA IF NOT EXISTS serving;
-- Airflow keeps its own records in a separate database on the same server.
CREATE DATABASE airflow;

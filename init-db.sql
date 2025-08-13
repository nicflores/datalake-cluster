-- Initialize PostgreSQL database for DuckLake metadata
-- This script runs automatically when the PostgreSQL container starts

-- Create the DuckLake catalog database (already created by POSTGRES_DB env var)
-- But we can add any additional setup here

-- Create a user for the application (if different from postgres)
-- CREATE USER ducklake_user WITH PASSWORD 'ducklake_password';
-- GRANT ALL PRIVILEGES ON DATABASE ducklake_catalog TO ducklake_user;

-- Any additional setup can go here
SELECT 'DuckLake PostgreSQL database initialized' as status;
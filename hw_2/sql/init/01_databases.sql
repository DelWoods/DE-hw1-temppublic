-- runs once on the first start of the postgres container (connected to POSTGRES_DB = dwh)
-- separate database for the Airflow metadata, so the warehouse stays clean:
CREATE DATABASE airflow;

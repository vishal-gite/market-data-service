\getenv db_password MARKET_DATA_DB_PASSWORD

CREATE EXTENSION IF NOT EXISTS timescaledb;
CREATE ROLE market_user LOGIN PASSWORD :'db_password';
GRANT CONNECT ON DATABASE market_data_db TO market_user;
GRANT USAGE, CREATE ON SCHEMA public TO market_user;

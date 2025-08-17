-- Database initialization script for lucas-iot-kafka-dbt
-- This script creates the meter_readings table with proper indexes

-- Create the meter_readings table
-- The connector will insert: timestamp (extracted), data (full JSON), ingestion_timestamp (auto)
CREATE TABLE IF NOT EXISTS meter_readings (
    id SERIAL PRIMARY KEY,
    data JSONB NOT NULL,
    ingestion_timestamp TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
);
--CREATE TABLE meter_readings (
--    kafka_topic VARCHAR(255),
--    kafka_partition INTEGER,
--    kafka_offset BIGINT,
--    json_data TEXT,
--    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
--    PRIMARY KEY (kafka_topic, kafka_partition, kafka_offset)
--);

-- Create index on extracted timestamp from JSONB for efficient querying
CREATE INDEX IF NOT EXISTS idx_meter_readings_timestamp ON meter_readings
USING BTREE ((data->>'timestamp'));

-- Create index on ingestion_timestamp for debugging and monitoring
CREATE INDEX IF NOT EXISTS idx_meter_readings_ingestion_timestamp ON meter_readings (ingestion_timestamp);

-- Grant permissions
GRANT ALL PRIVILEGES ON TABLE meter_readings TO postgres;
GRANT USAGE, SELECT ON SEQUENCE meter_readings_id_seq TO postgres;

-- Display table info
\d meter_readings;

-- Show indexes
\di meter_readings*;

-- SELECT data->>'meter_id' as meter_id,
--        data->>'timestamp' as reading_timestamp,
--        data->>'cumulative_active_energy_import_kwh' as cumulative_import,
--        ingestion_timestamp
-- FROM meter_readings
-- ORDER BY data->>'timestamp' DESC
-- LIMIT 10;

-- Create keyspace
CREATE KEYSPACE IF NOT EXISTS earthquake
WITH replication = {
    'class': 'SimpleStrategy',
    'replication_factor': 1
};

USE earthquake;

-- Table for raw events
CREATE TABLE IF NOT EXISTS raw_events (
    event_id TEXT PRIMARY KEY,
    event_timestamp TIMESTAMP,
    magnitude DOUBLE,
    latitude DOUBLE,
    longitude DOUBLE,
    depth DOUBLE,
    location TEXT,
    region TEXT,
    ingested_at TIMESTAMP
);

-- Table for critical alerts
CREATE TABLE IF NOT EXISTS critical_alerts (
    event_id TEXT PRIMARY KEY,
    event_timestamp TIMESTAMP,
    magnitude DOUBLE,
    latitude DOUBLE,
    longitude DOUBLE,
    depth DOUBLE,
    location TEXT,
    region TEXT,
    alert_time TIMESTAMP,
    severity TEXT
);

-- Verify tables created
DESCRIBE TABLES;


-- Indexes for queries
CREATE INDEX IF NOT EXISTS alerts_timestamp_idx ON critical_alerts (event_timestamp);
CREATE INDEX IF NOT EXISTS alerts_magnitude_idx ON critical_alerts (magnitude);






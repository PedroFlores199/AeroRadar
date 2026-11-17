CREATE DATABASE IF NOT EXISTS aero;
CREATE USER IF NOT EXISTS radar IDENTIFIED BY 'local-radar-demo';
CREATE TABLE IF NOT EXISTS aero.positions (icao String,eventTime Int64,publishedAt Int64,receivedAt Int64,payload String) ENGINE=ReplacingMergeTree(receivedAt) ORDER BY (icao,eventTime) TTL toDateTime(intDiv(receivedAt,1000))+INTERVAL 7 DAY;
CREATE TABLE IF NOT EXISTS aero.alerts (id String,type String,icao String,eventTime Int64,receivedAt Int64,payload String) ENGINE=ReplacingMergeTree(receivedAt) ORDER BY id TTL toDateTime(intDiv(receivedAt,1000))+INTERVAL 7 DAY;
CREATE TABLE IF NOT EXISTS aero.windows (minute Int64,zone String,receivedAt Int64,payload String) ENGINE=ReplacingMergeTree(receivedAt) ORDER BY (minute,zone) TTL toDateTime(intDiv(receivedAt,1000))+INTERVAL 7 DAY;
GRANT SELECT,INSERT ON aero.* TO radar;

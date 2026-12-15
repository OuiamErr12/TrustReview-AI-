-- Bases du Lakehouse et tables Bronze (ajout seul, contenu d'origine dans _raw).
CREATE DATABASE IF NOT EXISTS bronze LOCATION 'file:///lakehouse/bronze';
CREATE DATABASE IF NOT EXISTS silver LOCATION 'file:///lakehouse/silver';
CREATE DATABASE IF NOT EXISTS gold   LOCATION 'file:///lakehouse/gold';

-- Fichiers (Amazon 2023, Fake Reviews Dataset)
CREATE TABLE IF NOT EXISTS bronze.amazon_reviews_raw (
  _raw STRING, _parse_error STRING,
  _source STRING, _source_file STRING, _ingested_at TIMESTAMP, _run_id STRING, _ingest_date DATE)
USING DELTA PARTITIONED BY (_ingest_date)
COMMENT 'Avis Amazon Reviews 2023 bruts (une ligne JSON par avis), echantillon par categorie';

CREATE TABLE IF NOT EXISTS bronze.amazon_meta_raw (
  _raw STRING, _parse_error STRING,
  _source STRING, _source_file STRING, _ingested_at TIMESTAMP, _run_id STRING, _ingest_date DATE)
USING DELTA PARTITIONED BY (_ingest_date)
COMMENT 'Metadonnees produits Amazon 2023 brutes (produits cites par les avis echantillonnes)';

CREATE TABLE IF NOT EXISTS bronze.fake_reviews_raw (
  _raw STRING, _parse_error STRING,
  _source STRING, _source_file STRING, _ingested_at TIMESTAMP, _run_id STRING, _ingest_date DATE)
USING DELTA PARTITIONED BY (_ingest_date)
COMMENT 'Fake Reviews Dataset (OSF) : un enregistrement CSV par ligne, converti en JSON dans _raw';

-- CDC Debezium (couche vitesse, phase 3)
CREATE TABLE IF NOT EXISTS bronze.cdc_reviews (
  _raw STRING, _parse_error STRING, _kafka_key STRING, _kafka_topic STRING, _kafka_partition INT,
  _kafka_offset BIGINT, _kafka_timestamp TIMESTAMP,
  _source STRING, _ingested_at TIMESTAMP, _run_id STRING, _ingest_date DATE)
USING DELTA PARTITIONED BY (_ingest_date);

CREATE TABLE IF NOT EXISTS bronze.cdc_products (
  _raw STRING, _parse_error STRING, _kafka_key STRING, _kafka_topic STRING, _kafka_partition INT,
  _kafka_offset BIGINT, _kafka_timestamp TIMESTAMP,
  _source STRING, _ingested_at TIMESTAMP, _run_id STRING, _ingest_date DATE)
USING DELTA PARTITIONED BY (_ingest_date);

CREATE TABLE IF NOT EXISTS bronze.cdc_moderation (
  _raw STRING, _parse_error STRING, _kafka_key STRING, _kafka_topic STRING, _kafka_partition INT,
  _kafka_offset BIGINT, _kafka_timestamp TIMESTAMP,
  _source STRING, _ingested_at TIMESTAMP, _run_id STRING, _ingest_date DATE)
USING DELTA PARTITIONED BY (_ingest_date);

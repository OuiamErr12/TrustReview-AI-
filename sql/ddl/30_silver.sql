-- Tables Silver : nettoyées, typées, dédoublonnées - aucune donnée personnelle en clair.
CREATE TABLE IF NOT EXISTS silver.reviews (
  review_id STRING NOT NULL, source_system STRING, review_source STRING, product_id STRING, category STRING,
  user_pseudo_id STRING, rating TINYINT, title_clean STRING, text_clean STRING, text_lower STRING, text_hash STRING,
  review_ts TIMESTAMP, review_date DATE, helpful_vote INT, verified_purchase BOOLEAN, shop_review_id BIGINT,
  _lineage STRING, _ingested_at TIMESTAMP, _silver_at TIMESTAMP)
USING DELTA
COMMENT 'Avis nettoyes (Amazon historique + boutique CDC) - user_pseudo_id = HMAC-SHA256'
TBLPROPERTIES ('layer'='silver', 'contains_pii'='pseudonymised', 'retention_days'='730', 'source'='amazon_2023,shop_cdc');

CREATE TABLE IF NOT EXISTS silver.quarantine (
  quarantine_id STRING NOT NULL, entity STRING, review_id STRING, source_system STRING, review_source STRING,
  product_id STRING, user_pseudo_id STRING, rating_raw STRING, text_excerpt STRING, _reject_reason STRING,
  _lineage STRING, _ingested_at TIMESTAMP, _quarantined_at TIMESTAMP)
USING DELTA
COMMENT 'Lignes rejetees a l entree de Silver, avec la raison - pointeur _lineage vers Bronze'
TBLPROPERTIES ('layer'='silver', 'contains_pii'='pseudonymised');

CREATE TABLE IF NOT EXISTS silver.products (
  product_id STRING NOT NULL, title STRING, category STRING, main_category STRING, store STRING, price DOUBLE,
  average_rating DOUBLE, rating_number INT, product_source STRING, updated_at TIMESTAMP)
USING DELTA
COMMENT 'Referentiel produits (metadonnees Amazon 2023 + mises a jour du catalogue boutique)'
TBLPROPERTIES ('layer'='silver', 'contains_pii'='no');

CREATE TABLE IF NOT EXISTS silver.labelled_reviews (
  review_id STRING NOT NULL, category STRING, rating TINYINT, label_source STRING, label INT,
  text_clean STRING, text_lower STRING, text_hash STRING, _lineage STRING, _ingested_at TIMESTAMP, _silver_at TIMESTAMP)
USING DELTA
COMMENT 'Fake Reviews Dataset : label 1 = genere par ordinateur (CG), 0 = original (OR)'
TBLPROPERTIES ('layer'='silver', 'contains_pii'='no');

CREATE TABLE IF NOT EXISTS silver.moderation_decisions (
  decision_id BIGINT NOT NULL, review_id STRING, decision STRING, moderator STRING, decided_at TIMESTAMP,
  _lineage STRING, _ingested_at TIMESTAMP, _silver_at TIMESTAMP)
USING DELTA
COMMENT 'Decisions des moderateurs (CDC shop.moderation_decisions)'
TBLPROPERTIES ('layer'='silver', 'contains_pii'='no');

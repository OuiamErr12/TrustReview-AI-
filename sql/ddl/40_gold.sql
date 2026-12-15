-- Tables Gold : étoile, features, prédictions, seuils des règles (les agrégats sont recréés par gold_build).
CREATE TABLE IF NOT EXISTS gold.review_predictions (
  review_id STRING NOT NULL, p_suspect DOUBLE, is_suspect_ml BOOLEAN, threshold DOUBLE,
  model_version INT, scored_by STRING, scored_at TIMESTAMP)
USING DELTA
COMMENT 'Predictions horodatees - MERGE : version de modele superieure ou egale, batch prioritaire a version egale'
TBLPROPERTIES ('layer'='gold', 'contains_pii'='no');

CREATE TABLE IF NOT EXISTS gold.fact_review (
  review_id STRING NOT NULL, date_key INT, product_key STRING, category_key INT, rating TINYINT, status_key INT,
  user_pseudo_id STRING, p_suspect DOUBLE, is_suspect_ml BOOLEAN, flag_burst BOOLEAN, flag_user_rate BOOLEAN,
  flag_rating_dev BOOLEAN, is_suspect BOOLEAN, predicted_status STRING, moderation_status STRING,
  source_system STRING, review_source STRING, model_version INT, scored_by STRING, review_ts TIMESTAMP,
  _lineage STRING, _gold_at TIMESTAMP)
USING DELTA
COMMENT 'Fait au grain de l avis (une ligne par review_id)'
TBLPROPERTIES ('layer'='gold', 'contains_pii'='pseudonymised');

CREATE TABLE IF NOT EXISTS gold.rule_thresholds (
  rule STRING, percentile DOUBLE, value DOUBLE, n_observations BIGINT, computed_at TIMESTAMP)
USING DELTA
COMMENT 'Seuils des regles comportementales R1-R3 (percentile 99 mesure sur l historique)';

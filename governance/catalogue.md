# Catalogue des tables TrustReview

Généré le 2026-12-19 22:28 UTC par `governance/catalog.py`.

Catalogue léger adossé au Hive Metastore. OpenMetadata n'est pas utilisé : il demanderait
plusieurs Gio de RAM supplémentaires alors que Docker est déjà dimensionné au plus juste
pour Spark, Kafka et PostgreSQL. Le Metastore contient déjà le schéma, les commentaires
et les propriétés de tables ; ce script les rend lisibles.

## Lignage

```mermaid
flowchart LR
  amazon[Amazon Reviews 2023] --> bronzeF[bronze.amazon_*_raw]
  fake[Fake Reviews Dataset] --> bronzeL[bronze.fake_reviews_raw]
  shop[PostgreSQL shop] --> kafka[Kafka Debezium]
  kafka --> bronzeC[bronze.cdc_*]
  bronzeF --> silver[silver.reviews / products / labelled]
  bronzeL --> silver
  bronzeC --> silver
  silver --> gold[gold.fact_review + dimensions]
  gold --> cube[gold.agg_* + cube_reviews]
  silver --> ml[MLflow trustreview-classifier]
  ml --> gold
  cube --> ss[Dashboard Superset]
  gold --> ss
```

Chaîne texte : sources fichiers et boutique → Bronze → Silver (pseudonymisation, quarantaine)
→ Gold (étoile, règles, prédictions) → ML (champion) → agrégats / cube → dashboard Superset.

## Base `bronze`

### `bronze.amazon_meta_raw`

- Couche : `bronze`
- Description : Metadonnees produits Amazon 2023 brutes (produits cites par les avis echantillonnes)
- Propriétaire : `ingenieur_donnees`
- contains_pii : `raw`
- Fréquence de mise à jour : continu (streaming CDC) ou batch fichiers

| Colonne | Type | Commentaire |
| --- | --- | --- |
| `_raw` | `string` | — |
| `_parse_error` | `string` | — |
| `_source` | `string` | — |
| `_source_file` | `string` | — |
| `_ingested_at` | `timestamp` | — |
| `_run_id` | `string` | — |
| `_ingest_date` | `date` | — |

### `bronze.amazon_reviews_raw`

- Couche : `bronze`
- Description : Avis Amazon Reviews 2023 bruts (une ligne JSON par avis), echantillon par categorie
- Propriétaire : `ingenieur_donnees`
- contains_pii : `raw`
- Fréquence de mise à jour : continu (streaming CDC) ou batch fichiers

| Colonne | Type | Commentaire |
| --- | --- | --- |
| `_raw` | `string` | — |
| `_parse_error` | `string` | — |
| `_source` | `string` | — |
| `_source_file` | `string` | — |
| `_ingested_at` | `timestamp` | — |
| `_run_id` | `string` | — |
| `_ingest_date` | `date` | — |

### `bronze.cdc_moderation`

- Couche : `bronze`
- Description : —
- Propriétaire : `ingenieur_donnees`
- contains_pii : `raw`
- Fréquence de mise à jour : continu (streaming CDC) ou batch fichiers

| Colonne | Type | Commentaire |
| --- | --- | --- |
| `_raw` | `string` | — |
| `_parse_error` | `string` | — |
| `_kafka_key` | `string` | — |
| `_kafka_topic` | `string` | — |
| `_kafka_partition` | `int` | — |
| `_kafka_offset` | `bigint` | — |
| `_kafka_timestamp` | `timestamp` | — |
| `_source` | `string` | — |
| `_ingested_at` | `timestamp` | — |
| `_run_id` | `string` | — |
| `_ingest_date` | `date` | — |

### `bronze.cdc_products`

- Couche : `bronze`
- Description : —
- Propriétaire : `ingenieur_donnees`
- contains_pii : `raw`
- Fréquence de mise à jour : continu (streaming CDC) ou batch fichiers

| Colonne | Type | Commentaire |
| --- | --- | --- |
| `_raw` | `string` | — |
| `_parse_error` | `string` | — |
| `_kafka_key` | `string` | — |
| `_kafka_topic` | `string` | — |
| `_kafka_partition` | `int` | — |
| `_kafka_offset` | `bigint` | — |
| `_kafka_timestamp` | `timestamp` | — |
| `_source` | `string` | — |
| `_ingested_at` | `timestamp` | — |
| `_run_id` | `string` | — |
| `_ingest_date` | `date` | — |

### `bronze.cdc_reviews`

- Couche : `bronze`
- Description : —
- Propriétaire : `ingenieur_donnees`
- contains_pii : `raw`
- Fréquence de mise à jour : continu (streaming CDC) ou batch fichiers

| Colonne | Type | Commentaire |
| --- | --- | --- |
| `_raw` | `string` | — |
| `_parse_error` | `string` | — |
| `_kafka_key` | `string` | — |
| `_kafka_topic` | `string` | — |
| `_kafka_partition` | `int` | — |
| `_kafka_offset` | `bigint` | — |
| `_kafka_timestamp` | `timestamp` | — |
| `_source` | `string` | — |
| `_ingested_at` | `timestamp` | — |
| `_run_id` | `string` | — |
| `_ingest_date` | `date` | — |

### `bronze.fake_reviews_raw`

- Couche : `bronze`
- Description : Fake Reviews Dataset (OSF) : un enregistrement CSV par ligne, converti en JSON dans _raw
- Propriétaire : `ingenieur_donnees`
- contains_pii : `raw`
- Fréquence de mise à jour : continu (streaming CDC) ou batch fichiers

| Colonne | Type | Commentaire |
| --- | --- | --- |
| `_raw` | `string` | — |
| `_parse_error` | `string` | — |
| `_source` | `string` | — |
| `_source_file` | `string` | — |
| `_ingested_at` | `timestamp` | — |
| `_run_id` | `string` | — |
| `_ingest_date` | `date` | — |

### `bronze.smoke_test`

- Couche : `bronze`
- Description : —
- Propriétaire : `ingenieur_donnees`
- contains_pii : `raw`
- Fréquence de mise à jour : continu (streaming CDC) ou batch fichiers

| Colonne | Type | Commentaire |
| --- | --- | --- |
| `id` | `bigint` | — |
| `label` | `string` | — |
| `_ingested_at` | `timestamp` | — |

## Base `silver`

### `silver.labelled_reviews`

- Couche : `silver`
- Description : Fake Reviews Dataset : label 1 = genere par ordinateur (CG), 0 = original (OR)
- Propriétaire : `ingenieur_donnees`
- contains_pii : `no`
- Fréquence de mise à jour : micro-lot 5 s et batch

| Colonne | Type | Commentaire |
| --- | --- | --- |
| `review_id` | `string` | — |
| `category` | `string` | — |
| `rating` | `tinyint` | — |
| `label_source` | `string` | — |
| `label` | `int` | — |
| `text_clean` | `string` | — |
| `text_lower` | `string` | — |
| `text_hash` | `string` | — |
| `_lineage` | `string` | — |
| `_ingested_at` | `timestamp` | — |
| `_silver_at` | `timestamp` | — |

### `silver.moderation_decisions`

- Couche : `silver`
- Description : Decisions des moderateurs (CDC shop.moderation_decisions)
- Propriétaire : `ingenieur_donnees`
- contains_pii : `no`
- Fréquence de mise à jour : micro-lot 5 s et batch

| Colonne | Type | Commentaire |
| --- | --- | --- |
| `decision_id` | `bigint` | — |
| `review_id` | `string` | — |
| `decision` | `string` | — |
| `moderator` | `string` | — |
| `decided_at` | `timestamp` | — |
| `_lineage` | `string` | — |
| `_ingested_at` | `timestamp` | — |
| `_silver_at` | `timestamp` | — |

### `silver.products`

- Couche : `silver`
- Description : Referentiel produits (metadonnees Amazon 2023 + mises a jour du catalogue boutique)
- Propriétaire : `ingenieur_donnees`
- contains_pii : `no`
- Fréquence de mise à jour : micro-lot 5 s et batch

| Colonne | Type | Commentaire |
| --- | --- | --- |
| `product_id` | `string` | — |
| `title` | `string` | — |
| `category` | `string` | — |
| `main_category` | `string` | — |
| `store` | `string` | — |
| `price` | `double` | — |
| `average_rating` | `double` | — |
| `rating_number` | `int` | — |
| `product_source` | `string` | — |
| `updated_at` | `timestamp` | — |

### `silver.quarantine`

- Couche : `silver`
- Description : Lignes rejetees a l entree de Silver, avec la raison - pointeur _lineage vers Bronze
- Propriétaire : `ingenieur_donnees`
- contains_pii : `pseudonymised`
- Fréquence de mise à jour : micro-lot 5 s et batch

| Colonne | Type | Commentaire |
| --- | --- | --- |
| `quarantine_id` | `string` | — |
| `entity` | `string` | — |
| `review_id` | `string` | — |
| `source_system` | `string` | — |
| `review_source` | `string` | — |
| `product_id` | `string` | — |
| `user_pseudo_id` | `string` | — |
| `rating_raw` | `string` | — |
| `text_excerpt` | `string` | — |
| `_reject_reason` | `string` | — |
| `_lineage` | `string` | — |
| `_ingested_at` | `timestamp` | — |
| `_quarantined_at` | `timestamp` | — |

### `silver.reviews`

- Couche : `silver`
- Description : Avis nettoyes (Amazon historique + boutique CDC) - user_pseudo_id = HMAC-SHA256
- Propriétaire : `ingenieur_donnees`
- contains_pii : `pseudonymised`
- Fréquence de mise à jour : micro-lot 5 s et batch

| Colonne | Type | Commentaire |
| --- | --- | --- |
| `review_id` | `string` | — |
| `source_system` | `string` | — |
| `review_source` | `string` | — |
| `product_id` | `string` | — |
| `category` | `string` | — |
| `user_pseudo_id` | `string` | — |
| `rating` | `tinyint` | — |
| `title_clean` | `string` | — |
| `text_clean` | `string` | — |
| `text_lower` | `string` | — |
| `text_hash` | `string` | — |
| `review_ts` | `timestamp` | — |
| `review_date` | `date` | — |
| `helpful_vote` | `int` | — |
| `verified_purchase` | `boolean` | — |
| `shop_review_id` | `bigint` | — |
| `_lineage` | `string` | — |
| `_ingested_at` | `timestamp` | — |
| `_silver_at` | `timestamp` | — |

## Base `gold`

### `gold.agg_daily_category`

- Couche : `gold`
- Description : Agregat jour x categorie x source
- Propriétaire : `analyste_metier`
- contains_pii : `pseudonymised`
- Fréquence de mise à jour : micro-lot 5 s (fait) ; agrégats et cube au batch

| Colonne | Type | Commentaire |
| --- | --- | --- |
| `review_date` | `date` | — |
| `main_category` | `string` | — |
| `review_source` | `string` | — |
| `n_reviews` | `bigint` | — |
| `n_suspect` | `bigint` | — |
| `n_legit` | `bigint` | — |
| `n_suspect_ml` | `bigint` | — |
| `n_flag_burst` | `bigint` | — |
| `n_flag_user_rate` | `bigint` | — |
| `n_flag_rating_dev` | `bigint` | — |
| `n_fraud_confirmed` | `bigint` | — |
| `n_reviewed` | `bigint` | — |

### `gold.agg_monthly`

- Couche : `gold`
- Description : Agregat mensuel par categorie
- Propriétaire : `analyste_metier`
- contains_pii : `pseudonymised`
- Fréquence de mise à jour : micro-lot 5 s (fait) ; agrégats et cube au batch

| Colonne | Type | Commentaire |
| --- | --- | --- |
| `year` | `int` | — |
| `month` | `int` | — |
| `main_category` | `string` | — |
| `n_reviews` | `bigint` | — |
| `n_suspect` | `bigint` | — |
| `suspect_rate` | `double` | — |

### `gold.agg_product_risk`

- Couche : `gold`
- Description : Risque par produit (filtrer n_reviews >= 30 pour le classement)
- Propriétaire : `analyste_metier`
- contains_pii : `pseudonymised`
- Fréquence de mise à jour : micro-lot 5 s (fait) ; agrégats et cube au batch

| Colonne | Type | Commentaire |
| --- | --- | --- |
| `product_key` | `string` | — |
| `title` | `string` | — |
| `main_category` | `string` | — |
| `n_reviews` | `bigint` | — |
| `n_suspect` | `bigint` | — |
| `suspect_rate` | `double` | — |
| `avg_p_suspect` | `double` | — |

### `gold.cube_reviews`

- Couche : `gold`
- Description : —
- Propriétaire : `analyste_metier`
- contains_pii : `no`
- Fréquence de mise à jour : micro-lot 5 s (fait) ; agrégats et cube au batch

| Colonne | Type | Commentaire |
| --- | --- | --- |
| `main_category` | `string` | — |
| `year` | `int` | — |
| `month` | `int` | — |
| `rating` | `tinyint` | — |
| `gid` | `bigint` | — |
| `n_reviews` | `bigint` | — |
| `n_suspect` | `bigint` | — |
| `n_legit` | `bigint` | — |
| `suspect_rate` | `double` | — |

### `gold.dim_category`

- Couche : `gold`
- Description : Dimension categorie (categorie du jeu Amazon)
- Propriétaire : `analyste_metier`
- contains_pii : `no`
- Fréquence de mise à jour : micro-lot 5 s (fait) ; agrégats et cube au batch

| Colonne | Type | Commentaire |
| --- | --- | --- |
| `category_key` | `int` | — |
| `main_category` | `string` | — |

### `gold.dim_date`

- Couche : `gold`
- Description : Dimension calendrier
- Propriétaire : `analyste_metier`
- contains_pii : `no`
- Fréquence de mise à jour : micro-lot 5 s (fait) ; agrégats et cube au batch

| Colonne | Type | Commentaire |
| --- | --- | --- |
| `date_key` | `int` | — |
| `date` | `date` | — |
| `year` | `int` | — |
| `month` | `int` | — |
| `week` | `int` | — |
| `day_of_week` | `string` | — |

### `gold.dim_product`

- Couche : `gold`
- Description : Dimension produit
- Propriétaire : `analyste_metier`
- contains_pii : `no`
- Fréquence de mise à jour : micro-lot 5 s (fait) ; agrégats et cube au batch

| Colonne | Type | Commentaire |
| --- | --- | --- |
| `product_key` | `string` | — |
| `parent_asin` | `string` | — |
| `title` | `string` | — |
| `store` | `string` | — |
| `price` | `double` | — |
| `category` | `string` | — |

### `gold.dim_rating`

- Couche : `gold`
- Description : Dimension note
- Propriétaire : `analyste_metier`
- contains_pii : `no`
- Fréquence de mise à jour : micro-lot 5 s (fait) ; agrégats et cube au batch

| Colonne | Type | Commentaire |
| --- | --- | --- |
| `rating` | `tinyint` | — |
| `rating_label` | `string` | — |

### `gold.dim_status`

- Couche : `gold`
- Description : Dimension statut predit x statut de moderation
- Propriétaire : `analyste_metier`
- contains_pii : `no`
- Fréquence de mise à jour : micro-lot 5 s (fait) ; agrégats et cube au batch

| Colonne | Type | Commentaire |
| --- | --- | --- |
| `status_key` | `int` | — |
| `predicted_status` | `string` | — |
| `moderation_status` | `string` | — |

### `gold.fact_review`

- Couche : `gold`
- Description : Fait au grain de l avis (une ligne par review_id)
- Propriétaire : `analyste_metier`
- contains_pii : `pseudonymised`
- Fréquence de mise à jour : micro-lot 5 s (fait) ; agrégats et cube au batch

| Colonne | Type | Commentaire |
| --- | --- | --- |
| `review_id` | `string` | — |
| `date_key` | `int` | — |
| `product_key` | `string` | — |
| `category_key` | `int` | — |
| `rating` | `tinyint` | — |
| `status_key` | `int` | — |
| `user_pseudo_id` | `string` | — |
| `p_suspect` | `double` | — |
| `is_suspect_ml` | `boolean` | — |
| `flag_burst` | `boolean` | — |
| `flag_user_rate` | `boolean` | — |
| `flag_rating_dev` | `boolean` | — |
| `is_suspect` | `boolean` | — |
| `predicted_status` | `string` | — |
| `moderation_status` | `string` | — |
| `source_system` | `string` | — |
| `review_source` | `string` | — |
| `model_version` | `int` | — |
| `scored_by` | `string` | — |
| `review_ts` | `timestamp` | — |
| `_lineage` | `string` | — |
| `_gold_at` | `timestamp` | — |

### `gold.features_reviews`

- Couche : `gold`
- Description : Variables de style et signaux comportementaux ; dataset = scoring ou labelled
- Propriétaire : `analyste_metier`
- contains_pii : `pseudonymised`
- Fréquence de mise à jour : micro-lot 5 s (fait) ; agrégats et cube au batch

| Colonne | Type | Commentaire |
| --- | --- | --- |
| `review_id` | `string` | — |
| `dataset` | `string` | — |
| `category` | `string` | — |
| `rating` | `tinyint` | — |
| `label` | `int` | — |
| `n_chars` | `double` | — |
| `n_words` | `double` | — |
| `n_sentences` | `double` | — |
| `avg_word_len` | `double` | — |
| `lexical_diversity` | `double` | — |
| `upper_ratio` | `double` | — |
| `n_exclam` | `double` | — |
| `n_question` | `double` | — |
| `digit_ratio` | `double` | — |
| `first_person_ratio` | `double` | — |
| `is_extreme_rating` | `double` | — |
| `product_reviews_10min` | `bigint` | — |
| `user_reviews_day` | `bigint` | — |
| `product_avg_rating` | `double` | — |
| `flag_burst` | `boolean` | — |
| `flag_user_rate` | `boolean` | — |
| `flag_rating_dev` | `boolean` | — |
| `helpful_vote` | `int` | — |
| `verified_purchase` | `boolean` | — |
| `review_source` | `string` | — |

### `gold.review_predictions`

- Couche : `gold`
- Description : Predictions horodatees - MERGE : version de modele superieure ou egale, batch prioritaire a version egale
- Propriétaire : `analyste_metier`
- contains_pii : `no`
- Fréquence de mise à jour : micro-lot 5 s (fait) ; agrégats et cube au batch

| Colonne | Type | Commentaire |
| --- | --- | --- |
| `review_id` | `string` | — |
| `p_suspect` | `double` | — |
| `is_suspect_ml` | `boolean` | — |
| `threshold` | `double` | — |
| `model_version` | `int` | — |
| `scored_by` | `string` | — |
| `scored_at` | `timestamp` | — |

### `gold.rule_thresholds`

- Couche : `gold`
- Description : Seuils des regles comportementales R1-R3 (percentile 99 mesure sur l historique)
- Propriétaire : `analyste_metier`
- contains_pii : `pseudonymised`
- Fréquence de mise à jour : micro-lot 5 s (fait) ; agrégats et cube au batch

| Colonne | Type | Commentaire |
| --- | --- | --- |
| `rule` | `string` | — |
| `percentile` | `double` | — |
| `value` | `double` | — |
| `n_observations` | `bigint` | — |
| `computed_at` | `timestamp` | — |

## Tables contenant des données personnelles

Une donnée pseudonymisée reste une donnée personnelle au sens du RGPD.

- `bronze.amazon_meta_raw`
- `bronze.amazon_reviews_raw`
- `bronze.cdc_moderation`
- `bronze.cdc_products`
- `bronze.cdc_reviews`
- `bronze.fake_reviews_raw`
- `bronze.smoke_test`
- `silver.quarantine`
- `silver.reviews`
- `gold.agg_daily_category`
- `gold.agg_monthly`
- `gold.agg_product_risk`
- `gold.fact_review`
- `gold.features_reviews`
- `gold.rule_thresholds`

Bronze conserve le JSON d'origine (`_raw`), donc les identifiants en clair.
Silver et Gold n'exposent que `user_pseudo_id` (HMAC-SHA256).


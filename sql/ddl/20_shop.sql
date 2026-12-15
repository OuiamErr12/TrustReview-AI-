-- Base métier `shop` (boutique simulée). Exécuté par le propriétaire shop_app ; rejouable.
CREATE TABLE IF NOT EXISTS products (
  product_id      TEXT PRIMARY KEY,            -- parent_asin Amazon
  title           TEXT,
  main_category   TEXT,
  store           TEXT,
  price           DOUBLE PRECISION,
  average_rating  DOUBLE PRECISION,
  rating_number   INT,
  updated_at      TIMESTAMPTZ NOT NULL DEFAULT now());

-- Pas de contrainte CHECK sur rating ni text : un avis mal formé doit pouvoir arriver jusqu'à la quarantaine Silver.
CREATE TABLE IF NOT EXISTS reviews (
  id                BIGSERIAL PRIMARY KEY,
  product_id        TEXT NOT NULL REFERENCES products(product_id),
  user_ref          TEXT NOT NULL,             -- identifiant utilisateur en clair (pseudonymisé en Silver)
  rating            SMALLINT,
  title             TEXT,
  text              TEXT,
  helpful_vote      INT DEFAULT 0,
  verified_purchase BOOLEAN,
  origin_review_ts  BIGINT,                    -- horodatage Amazon d'origine (ms), pour source = replay_amazon
  source            TEXT NOT NULL CHECK (source IN ('replay_amazon', 'injected_cg', 'synthetic_burst')),
  created_at        TIMESTAMPTZ NOT NULL DEFAULT now());

CREATE TABLE IF NOT EXISTS moderation_decisions (
  id          BIGSERIAL PRIMARY KEY,
  review_id   TEXT NOT NULL,                   -- review_id Silver (SHA-256)
  decision    TEXT NOT NULL CHECK (decision IN ('pending', 'fraud_confirmed', 'review_restored')),
  moderator   TEXT NOT NULL DEFAULT current_user,
  comment     TEXT,
  decided_at  TIMESTAMPTZ NOT NULL DEFAULT now());

-- File de modération alimentée depuis Gold (flux F5) : NON publiée par Debezium, pour éviter une boucle.
CREATE TABLE IF NOT EXISTS moderation_queue (
  review_id      TEXT PRIMARY KEY,
  shop_review_id BIGINT,
  product_id     TEXT,
  p_suspect      DOUBLE PRECISION,
  reasons        TEXT,
  model_version  INT,
  queued_at      TIMESTAMPTZ NOT NULL DEFAULT now());

-- Publication logique lue par Debezium (pgoutput) : trois tables seulement.
DO $$ BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'trustreview_pub') THEN
    CREATE PUBLICATION trustreview_pub FOR TABLE products, reviews, moderation_decisions;
  END IF;
END $$;

-- Droits du § 9.3
GRANT USAGE ON SCHEMA public TO debezium, moderator;
GRANT SELECT ON products, reviews, moderation_decisions TO debezium;
GRANT SELECT ON moderation_queue TO moderator;
GRANT INSERT ON moderation_decisions TO moderator;
GRANT USAGE ON SEQUENCE moderation_decisions_id_seq TO moderator;

-- Rôles en lecture seule (rejouable). Les mots de passe viennent de psql -v.
-- grafana_ro : base ops uniquement. Aucun accès à shop, donc pas aux user_ref en clair.

DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'grafana_ro') THEN
    CREATE ROLE grafana_ro LOGIN PASSWORD 'placeholder';
  END IF;
END $$;

GRANT CONNECT ON DATABASE ops TO grafana_ro;

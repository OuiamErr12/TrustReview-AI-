-- Droits grafana_ro dans la base ops (à exécuter connecté à ops).
GRANT USAGE ON SCHEMA ops TO grafana_ro;
GRANT SELECT ON ALL TABLES IN SCHEMA ops TO grafana_ro;
ALTER DEFAULT PRIVILEGES IN SCHEMA ops GRANT SELECT ON TABLES TO grafana_ro;
REVOKE INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA ops FROM grafana_ro;

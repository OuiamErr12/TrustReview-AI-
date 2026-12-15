"""Accès à la base PostgreSQL `ops` (registre des fichiers, métriques, journaux) depuis le driver Spark."""
import os
from contextlib import contextmanager

import psycopg2

OPS_DDL = """
CREATE SCHEMA IF NOT EXISTS ops;
CREATE TABLE IF NOT EXISTS ops.ingested_files (
  file_path     TEXT NOT NULL,
  file_sha256   TEXT NOT NULL,
  target_table  TEXT NOT NULL,
  file_bytes    BIGINT,
  file_records  BIGINT,      -- comptage indépendant (Python) des enregistrements du fichier
  loaded_rows   BIGINT,      -- lignes réellement écrites en Bronze
  run_id        TEXT,
  loaded_at     TIMESTAMPTZ DEFAULT now(),
  PRIMARY KEY (file_path, file_sha256, target_table));
CREATE TABLE IF NOT EXISTS ops.batch_runs (
  run_id TEXT, job TEXT, started_at TIMESTAMPTZ, ended_at TIMESTAMPTZ, status TEXT, details JSONB);
CREATE TABLE IF NOT EXISTS ops.stream_metrics (
  batch_id BIGINT, query_name TEXT, ts TIMESTAMPTZ,
  num_input_rows BIGINT, input_rows_per_second DOUBLE PRECISION,
  processed_rows_per_second DOUBLE PRECISION, batch_duration_ms BIGINT,
  max_offsets_behind_latest BIGINT, n_predictions INT, n_suspect INT,
  n_parse_errors INT, latency_p50_ms INT, latency_p95_ms INT,
  PRIMARY KEY (query_name, batch_id));
CREATE TABLE IF NOT EXISTS ops.stream_heartbeat (
  query_name TEXT PRIMARY KEY, last_batch_id BIGINT, last_seen TIMESTAMPTZ);
-- Droit à l'effacement (§ 9.5). Aucune table ne garde le user_id en clair : seulement son pseudonyme HMAC.
CREATE TABLE IF NOT EXISTS ops.erasure_requests (
  request_id SERIAL PRIMARY KEY, requested_at TIMESTAMPTZ DEFAULT now(),
  processed_at TIMESTAMPTZ, status TEXT DEFAULT 'pending');
ALTER TABLE ops.erasure_requests DROP COLUMN IF EXISTS user_id;
ALTER TABLE ops.erasure_requests ADD COLUMN IF NOT EXISTS user_pseudo_id TEXT;
ALTER TABLE ops.erasure_requests ADD COLUMN IF NOT EXISTS id_kind TEXT;
ALTER TABLE ops.erasure_requests ADD COLUMN IF NOT EXISTS rows_deleted JSONB;
ALTER TABLE ops.erasure_requests ADD COLUMN IF NOT EXISTS error TEXT;
CREATE TABLE IF NOT EXISTS ops.erased_users (
  user_pseudo_id TEXT PRIMARY KEY, erased_at TIMESTAMPTZ DEFAULT now(), request_id INT);
"""


@contextmanager
def ops_conn():
    conn = psycopg2.connect(host="postgres", port=5432, dbname="ops", user="ops_app",
                            password=os.environ["OPS_DB_PASSWORD"])
    try:
        yield conn
        conn.commit()
    finally:
        conn.close()


def ensure_ops_schema() -> None:
    with ops_conn() as c, c.cursor() as cur:
        cur.execute(OPS_DDL)


def erased_pseudo_ids() -> list[str]:
    """Liste de blocage : pseudonymes des utilisateurs effacés (lue à chaque lot batch et micro-lot streaming)."""
    with ops_conn() as c, c.cursor() as cur:
        cur.execute("SELECT to_regclass('ops.erased_users') IS NOT NULL")
        if not cur.fetchone()[0]:
            return []
        cur.execute("SELECT user_pseudo_id FROM ops.erased_users")
        return [r[0] for r in cur.fetchall()]


def is_ingested(path: str, sha: str, table: str) -> bool:
    with ops_conn() as c, c.cursor() as cur:
        cur.execute("SELECT 1 FROM ops.ingested_files WHERE file_path=%s AND file_sha256=%s AND target_table=%s",
                    (path, sha, table))
        return cur.fetchone() is not None


def register_file(path, sha, table, size, records, loaded, run_id) -> None:
    with ops_conn() as c, c.cursor() as cur:
        cur.execute("""INSERT INTO ops.ingested_files
                       (file_path, file_sha256, target_table, file_bytes, file_records, loaded_rows, run_id)
                       VALUES (%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING""",
                    (path, sha, table, size, records, loaded, run_id))

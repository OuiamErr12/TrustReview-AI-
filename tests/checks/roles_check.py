"""Vérifie que grafana_ro lit ops.stream_metrics et ne se connecte pas à shop."""
import os
import sys

import psycopg2

HOST = os.environ.get("PGHOST", "postgres")
PWD = os.environ["GRAFANA_RO_PASSWORD"]


def main() -> int:
    conn = psycopg2.connect(host=HOST, dbname="ops", user="grafana_ro", password=PWD)
    with conn, conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM ops.stream_metrics")
        n = cur.fetchone()[0]
        print(f"grafana_ro SELECT ops.stream_metrics OK ({n} lignes)")
        try:
            cur.execute("CREATE TABLE ops._role_should_fail (id INT)")
            print("ECHEC : grafana_ro a pu créer une table")
            return 1
        except psycopg2.Error:
            conn.rollback()
            print("grafana_ro CREATE TABLE refusé OK")
    conn.close()

    try:
        psycopg2.connect(host=HOST, dbname="shop", user="grafana_ro", password=PWD)
        print("ECHEC : grafana_ro s'est connecté à shop")
        return 1
    except psycopg2.Error:
        print("grafana_ro CONNECT shop refusé OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())

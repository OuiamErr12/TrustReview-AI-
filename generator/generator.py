"""Générateur d'avis TrustReview : alimente la base PostgreSQL `shop` (capturée par Debezium).

Modes :
  catalog    charge shop.products depuis les métadonnées Amazon (produits cités par la réserve du générateur)
  replay     rejoue des avis Amazon réels de la réserve (période récente, exclue de l'historique)
             et injecte une part d'avis générés (CG) : --cg-ratio
  burst      rafale d'avis synthétiques sur un même produit (signal comportemental R1)
  single     insère un seul avis CG (avis vedette de la démonstration) et affiche son id
  malformed  insère un avis volontairement incohérent (note 9, texte vide) pour tester la quarantaine

Exemples :
  docker compose run --rm generator --mode catalog
  docker compose run --rm generator --mode replay --rate 20 --duration 120 --cg-ratio 0.1
  docker compose run --rm generator --mode burst --product B000XXXX --rate 50 --duration 60
"""
import argparse
import csv
import glob
import gzip
import json
import os
import random
import sys
import time

import psycopg2
from psycopg2.extras import execute_values

csv.field_size_limit(sys.maxsize)
DATA = os.environ.get("GENERATOR_DATA", "/data")
SOURCES = ("replay_amazon", "injected_cg", "synthetic_burst")


def connect():
    return psycopg2.connect(host="postgres", dbname="shop", user="shop_app", password=os.environ["SHOP_DB_PASSWORD"])


def replay_files():
    files = sorted(glob.glob(f"{DATA}/replay/amazon/*.jsonl.gz")) or sorted(glob.glob(f"{DATA}/sample/replay/amazon/*.jsonl.gz"))
    if not files:
        sys.exit("Aucune réserve d'avis trouvée (data/replay/amazon ou data/sample/replay/amazon).")
    return files


def meta_files():
    return sorted(glob.glob(f"{DATA}/landing/amazon/meta/*.jsonl.gz")) or sorted(glob.glob(f"{DATA}/sample/amazon/meta/*.jsonl.gz"))


def cg_texts():
    """Textes CG : jeu de test exporté par l'entraînement (phase 6) s'il existe, sinon le CSV complet."""
    path = f"{DATA}/replay/cg_test.csv"
    if not os.path.exists(path):
        path = next(iter(glob.glob(f"{DATA}/landing/fake_reviews/*.csv") + glob.glob(f"{DATA}/sample/fake_reviews/*.csv")))
    with open(path, encoding="utf-8", newline="") as f:
        rows = [r for r in csv.DictReader(f) if r.get("label") == "CG"]
    return path, rows


def to_float(v):
    try:
        return float(str(v).replace("$", "").replace(",", ""))
    except (TypeError, ValueError):
        return None


def mode_catalog(conn, args):
    wanted = set()
    for fp in replay_files():
        with gzip.open(fp, "rt", encoding="utf-8") as f:
            for line in f:
                try:
                    wanted.add(json.loads(line)["parent_asin"])
                except (ValueError, KeyError):
                    pass
    rows = []
    for fp in meta_files():
        with gzip.open(fp, "rt", encoding="utf-8") as f:
            for line in f:
                m = json.loads(line)
                if m.get("parent_asin") in wanted:
                    rows.append((m["parent_asin"], (m.get("title") or "")[:500], m.get("main_category"), m.get("store"),
                                 to_float(m.get("price")), to_float(m.get("average_rating")), m.get("rating_number")))
    with conn.cursor() as cur:
        execute_values(cur, """INSERT INTO products (product_id, title, main_category, store, price, average_rating, rating_number)
                               VALUES %s ON CONFLICT (product_id) DO NOTHING""", rows, page_size=1000)
    conn.commit()
    print(f"catalog : {len(wanted)} produits cités par la réserve, {len(rows)} trouvés dans les métadonnées")


def iter_replay(start):
    """Avis de la réserve, en alternant les catégories, à partir de la position `start`."""
    handles = [gzip.open(fp, "rt", encoding="utf-8") for fp in replay_files()]
    i = 0
    while handles:
        for h in list(handles):
            line = h.readline()
            if not line:
                handles.remove(h)
                continue
            if i >= start:
                yield json.loads(line)
            i += 1


def insert_review(cur, product_id, user_ref, rating, title, text, source, origin_ts=None, helpful=0, verified=None):
    assert source in SOURCES
    cur.execute("""INSERT INTO reviews (product_id, user_ref, rating, title, text, helpful_vote, verified_purchase,
                                        origin_review_ts, source)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING id""",
                (product_id, user_ref, rating, title, text, helpful, verified, origin_ts, source))
    return cur.fetchone()[0]


def paced(rate, duration):
    """Cadence : renvoie l'indice de chaque insertion, à `rate` par seconde, pendant `duration` secondes."""
    t0, n = time.time(), 0
    while time.time() - t0 < duration:
        yield n
        n += 1
        delay = t0 + n / rate - time.time()
        if delay > 0:
            time.sleep(delay)


def mode_replay(conn, args):
    rnd = random.Random(args.seed)
    _, cg = cg_texts()
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM reviews WHERE source = 'replay_amazon'")
        start = cur.fetchone()[0]
        cur.execute("SELECT product_id FROM products")
        products = [r[0] for r in cur.fetchall()]
    known = set(products)
    stream = iter_replay(start)
    counts = {s: 0 for s in SOURCES}
    with conn.cursor() as cur:
        for _ in paced(args.rate, args.duration):
            if rnd.random() < args.cg_ratio:
                r = rnd.choice(cg)
                insert_review(cur, rnd.choice(products), f"cg_user_{rnd.randrange(10_000)}",
                              int(float(r["rating"])), "", r["text_"], "injected_cg")
                counts["injected_cg"] += 1
            else:
                rec = next(stream, None)
                while rec is not None and rec["parent_asin"] not in known:
                    rec = next(stream, None)
                if rec is None:
                    print("Réserve épuisée.")
                    break
                insert_review(cur, rec["parent_asin"], rec["user_id"], int(rec["rating"]), rec.get("title"),
                              rec.get("text"), "replay_amazon", int(rec["timestamp"]), rec.get("helpful_vote", 0),
                              rec.get("verified_purchase"))
                counts["replay_amazon"] += 1
            conn.commit()
    print(f"replay : {counts}")


def mode_burst(conn, args):
    rnd = random.Random(args.seed)
    _, cg = cg_texts()
    n = 0
    with conn.cursor() as cur:
        for _ in paced(args.rate, args.duration):
            r = rnd.choice(cg)
            insert_review(cur, args.product, f"burst_user_{rnd.randrange(50)}", 5, "", r["text_"], "synthetic_burst")
            conn.commit()
            n += 1
    print(f"burst : {n} avis sur {args.product}")


def mode_single(conn, args):
    path, cg = cg_texts()
    r = cg[args.id % len(cg)]
    with conn.cursor() as cur:
        product = args.product
        if not product:
            cur.execute("SELECT product_id FROM products ORDER BY product_id LIMIT 1")
            product = cur.fetchone()[0]
        rid = insert_review(cur, product, "demo_user", int(float(r["rating"])), "", r["text_"], "injected_cg")
    conn.commit()
    print(json.dumps({"shop_review_id": rid, "product_id": product, "cg_source": path, "cg_index": args.id}))


def mode_malformed(conn, args):
    with conn.cursor() as cur:
        cur.execute("SELECT product_id FROM products ORDER BY product_id LIMIT 1")
        rid = insert_review(cur, cur.fetchone()[0], "malformed_user", 9, "Avis incoherent", "", "synthetic_burst")
    conn.commit()
    print(json.dumps({"shop_review_id": rid, "rating": 9, "text": ""}))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--mode", required=True, choices=["catalog", "replay", "burst", "single", "malformed"])
    p.add_argument("--rate", type=float, default=20)
    p.add_argument("--duration", type=float, default=60)
    p.add_argument("--cg-ratio", type=float, default=0.1)
    p.add_argument("--product")
    p.add_argument("--id", type=int, default=0)
    p.add_argument("--seed", type=int, default=42)
    args = p.parse_args()
    conn = connect()
    {"catalog": mode_catalog, "replay": mode_replay, "burst": mode_burst,
     "single": mode_single, "malformed": mode_malformed}[args.mode](conn, args)
    conn.close()


if __name__ == "__main__":
    main()

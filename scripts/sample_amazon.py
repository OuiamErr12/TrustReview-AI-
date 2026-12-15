"""Télécharge en flux Amazon Reviews 2023 et ne garde qu'un échantillon (le disque ne permet pas les 9 Go complets).

Pour chaque catégorie :
  1. lit le fichier d'avis distant ligne par ligne (gzip en flux, rien n'est stocké en entier) ;
  2. garde une ligne si crc32(ligne) < taux * 2^32 : échantillon déterministe, identique à chaque exécution ;
  3. range les avis gardés selon leur date : avant --cutoff -> historique (data/landing), après -> réserve
     du générateur (data/replay), exclue de l'historique ;
  4. écarte les avis des utilisateurs effacés (ops.erased_users, droit à l'effacement) ;
  5. lit le fichier de métadonnées et ne garde que les produits cités par les avis échantillonnés.
Un manifeste JSON (data/landing/amazon/manifest.json) enregistre les comptages réels.

Usage : python scripts/sample_amazon.py --target-total 1000000 --cutoff 2023-01-01
"""
import argparse
import gzip
import hashlib
import json
import os
import re
import sys
import time
import urllib.request
import zlib
from datetime import datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))
from common.erased_filter import erased_pseudo_ids_via_docker, hmac_key_from_env_or_file, line_is_erased  # noqa: E402

BASE = "https://mcauleylab.ucsd.edu/public_datasets/data/amazon_2023/raw"
# Nombre d'avis par catégorie publié sur https://amazon-reviews-2023.github.io/ (colonne #Rating)
PUBLISHED_RATINGS = {"Pet_Supplies": 16_800_000, "Toys_and_Games": 16_300_000, "Sports_and_Outdoors": 19_600_000}
PARENT_ASIN_RE = re.compile(rb'"parent_asin":\s*"([^"]+)"')


def open_remote_gzip(url, retries=3):
    for attempt in range(1, retries + 1):
        try:
            resp = urllib.request.urlopen(url, timeout=120)
            return resp, gzip.GzipFile(fileobj=resp)
        except Exception as exc:  # réseau : on réessaie
            print(f"  tentative {attempt} échouée pour {url} : {exc}", flush=True)
            time.sleep(10 * attempt)
    raise RuntimeError(f"Impossible d'ouvrir {url}")


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def sample_reviews(cat, rate, cutoff_ms, landing, replay, limit_lines=None, erased=frozenset(), key=b""):
    url = f"{BASE}/review_categories/{cat}.jsonl.gz"
    threshold = int(rate * 2**32)
    hist_path = os.path.join(landing, "reviews", f"{cat}.jsonl.gz")
    rep_path = os.path.join(replay, f"{cat}.jsonl.gz")
    stats = {"url": url, "lines_read": 0, "kept": 0, "history": 0, "replay": 0, "unparseable_kept": 0,
             "erased_skipped": 0}
    asins = set()
    resp, gz = open_remote_gzip(url)
    stats["content_length"] = int(resp.headers.get("Content-Length", 0))
    with gzip.open(hist_path + ".part", "wb") as hist, gzip.open(rep_path + ".part", "wb") as rep:
        for line in gz:
            stats["lines_read"] += 1
            if limit_lines and stats["lines_read"] > limit_lines:
                break
            if zlib.crc32(line) >= threshold:
                continue
            if line_is_erased(line, erased, key):
                stats["erased_skipped"] += 1
                continue
            stats["kept"] += 1
            try:
                rec = json.loads(line)
                ts = int(rec["timestamp"])
                asins.add(rec["parent_asin"])
            except Exception:
                # ligne illisible : gardée dans l'historique, Bronze la signalera (_parse_error)
                stats["unparseable_kept"] += 1
                hist.write(line)
                stats["history"] += 1
                continue
            if ts >= cutoff_ms:
                rep.write(line)
                stats["replay"] += 1
            else:
                hist.write(line)
                stats["history"] += 1
            if stats["lines_read"] % 2_000_000 == 0:
                print(f"  {cat} : {stats['lines_read']:,} lues, {stats['kept']:,} gardées", flush=True)
    os.replace(hist_path + ".part", hist_path)
    os.replace(rep_path + ".part", rep_path)
    stats["history_file"], stats["replay_file"] = hist_path, rep_path
    stats["history_sha256"], stats["replay_sha256"] = sha256_file(hist_path), sha256_file(rep_path)
    return stats, asins


def filter_meta(cat, asins, landing, limit_lines=None):
    url = f"{BASE}/meta_categories/meta_{cat}.jsonl.gz"
    out = os.path.join(landing, "meta", f"meta_{cat}.jsonl.gz")
    stats = {"url": url, "lines_read": 0, "kept": 0}
    wanted = {a.encode() for a in asins}
    resp, gz = open_remote_gzip(url)
    stats["content_length"] = int(resp.headers.get("Content-Length", 0))
    with gzip.open(out + ".part", "wb") as f:
        for line in gz:
            stats["lines_read"] += 1
            if limit_lines and stats["lines_read"] > limit_lines:
                break
            m = PARENT_ASIN_RE.search(line)
            if m and m.group(1) in wanted:
                f.write(line)
                stats["kept"] += 1
    os.replace(out + ".part", out)
    stats["file"], stats["sha256"] = out, sha256_file(out)
    return stats


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--categories", default="Pet_Supplies,Toys_and_Games,Sports_and_Outdoors")
    p.add_argument("--target-total", type=int, default=1_000_000)
    p.add_argument("--cutoff", default="2023-01-01", help="date UTC : avis plus récents réservés au générateur")
    p.add_argument("--data-dir", default="data")
    p.add_argument("--limit-lines", type=int, default=None, help="test rapide : nombre maximal de lignes lues")
    a = p.parse_args()

    cats = a.categories.split(",")
    erased = erased_pseudo_ids_via_docker()
    key = hmac_key_from_env_or_file() if erased else b""
    print(f"Utilisateurs effacés exclus : {len(erased)}", flush=True)
    landing = os.path.join(a.data_dir, "landing", "amazon")
    replay = os.path.join(a.data_dir, "replay", "amazon")
    for d in (os.path.join(landing, "reviews"), os.path.join(landing, "meta"), replay):
        os.makedirs(d, exist_ok=True)
    cutoff_ms = int(datetime.strptime(a.cutoff, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp() * 1000)
    manifest_path = os.path.join(landing, "manifest.json")
    manifest = json.load(open(manifest_path)) if os.path.exists(manifest_path) else {}
    manifest.update({"target_total": a.target_total, "cutoff_utc": a.cutoff, "sampling": "crc32(ligne) < taux * 2^32"})
    manifest.setdefault("categories", {})

    for cat in cats:
        if manifest["categories"].get(cat, {}).get("done"):
            print(f"{cat} déjà échantillonnée, ignorée.")
            continue
        rate = (a.target_total / len(cats)) / PUBLISHED_RATINGS[cat]
        t0 = time.time()
        print(f"{cat} : taux d'échantillonnage {rate:.5f}", flush=True)
        rstats, asins = sample_reviews(cat, rate, cutoff_ms, landing, replay, a.limit_lines, erased, key)
        mstats = filter_meta(cat, asins, landing, a.limit_lines)
        manifest["categories"][cat] = {"rate": rate, "reviews": rstats, "meta": mstats,
                                       "distinct_parent_asin": len(asins),
                                       "seconds": round(time.time() - t0), "done": a.limit_lines is None}
        json.dump(manifest, open(manifest_path, "w"), indent=2)
        print(f"{cat} terminé : {json.dumps(manifest['categories'][cat])}", flush=True)
    print("FIN")


if __name__ == "__main__":
    sys.exit(main())

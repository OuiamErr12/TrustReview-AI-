"""Construit l'échantillon versionné data/sample/ (quelques milliers de lignes) à partir de data/landing.

- Amazon : ~2 000 avis d'historique par catégorie (sélection déterministe par crc32), les métadonnées
  des produits cités, et 300 avis de la réserve du générateur par catégorie ;
- Fake Reviews Dataset : un enregistrement sur 13 (~3 100 lignes, classes CG/OR conservées) ;
- une ligne JSON volontairement tronquée dans les avis Pet_Supplies, pour tester _parse_error et la quarantaine ;
- aucun avis d'un utilisateur effacé (ops.erased_users, droit à l'effacement) : l'échantillon est versionné dans Git.

Usage (sur l'hôte, après download_data) : python scripts/seed_sample.py
La liste des utilisateurs effacés est lue par `docker compose exec postgres` et la clé HMAC dans .env.
"""
import csv
import gzip
import json
import os
import re
import sys
import zlib

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "src"))
from common.erased_filter import erased_pseudo_ids_via_docker, hmac_key_from_env_or_file, line_is_erased  # noqa: E402

csv.field_size_limit(sys.maxsize)
LANDING, SAMPLE = "data/landing", "data/sample"
PER_CAT, REPLAY_PER_CAT = 2000, 300
MALFORMED = b'{"rating": 5.0, "title": "Avis tronque volontairement", "text": "Ce JSON est coupe\n'


ERASED, KEY = set(), b""


def take(src, dst, keep, limit):
    asins, n = set(), 0
    with gzip.open(src, "rb") as fi, gzip.open(dst, "wb") as fo:
        for line in fi:
            if n >= limit:
                break
            if keep(line) and not line_is_erased(line, ERASED, KEY):
                fo.write(line)
                n += 1
                m = re.search(rb'"parent_asin":\s*"([^"]+)"', line)
                if m:
                    asins.add(m.group(1))
    return n, asins


def main():
    global ERASED, KEY
    ERASED = erased_pseudo_ids_via_docker()
    KEY = hmac_key_from_env_or_file() if ERASED else b""
    print(f"Utilisateurs effacés exclus : {len(ERASED)}")
    cats = sorted(os.path.basename(p).replace(".jsonl.gz", "")
                  for p in os.listdir(os.path.join(LANDING, "amazon", "reviews")) if p.endswith(".jsonl.gz"))
    for d in ("amazon/reviews", "amazon/meta", "replay/amazon", "fake_reviews"):
        os.makedirs(os.path.join(SAMPLE, d), exist_ok=True)
    report = {}
    for cat in cats:
        dst = os.path.join(SAMPLE, "amazon", "reviews", f"{cat}.jsonl.gz")
        n, asins = take(os.path.join(LANDING, "amazon", "reviews", f"{cat}.jsonl.gz"), dst,
                        lambda l: zlib.crc32(l) % 1000 < 8, PER_CAT)
        if cat == "Pet_Supplies":
            with gzip.open(dst, "ab") as f:
                f.write(MALFORMED)
            n += 1
        rn, rasins = take(os.path.join("data", "replay", "amazon", f"{cat}.jsonl.gz"),
                          os.path.join(SAMPLE, "replay", "amazon", f"{cat}.jsonl.gz"), lambda l: True, REPLAY_PER_CAT)
        wanted, kept = asins | rasins, 0
        with gzip.open(os.path.join(LANDING, "amazon", "meta", f"meta_{cat}.jsonl.gz"), "rb") as fi, \
                gzip.open(os.path.join(SAMPLE, "amazon", "meta", f"meta_{cat}.jsonl.gz"), "wb") as fo:
            for line in fi:
                m = re.search(rb'"parent_asin":\s*"([^"]+)"', line)
                if m and m.group(1) in wanted:
                    fo.write(line)
                    kept += 1
        report[cat] = {"reviews": n, "replay": rn, "meta": kept}

    src = os.path.join(LANDING, "fake_reviews", "fake_reviews_dataset.csv")
    with open(src, encoding="utf-8", newline="") as fi, \
            open(os.path.join(SAMPLE, "fake_reviews", "fake_reviews_sample.csv"), "w", encoding="utf-8", newline="") as fo:
        r = csv.DictReader(fi)
        w = csv.DictWriter(fo, fieldnames=r.fieldnames, quoting=csv.QUOTE_MINIMAL)
        w.writeheader()
        report["fake_reviews"] = sum(1 for i, row in enumerate(r) if i % 13 == 0 and (w.writerow(row) or True))
    json.dump(report, open(os.path.join(SAMPLE, "sample_manifest.json"), "w"), indent=2)
    print(json.dumps(report))


if __name__ == "__main__":
    main()

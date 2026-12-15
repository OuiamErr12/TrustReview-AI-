"""Recherche, par pseudonyme uniquement, d'un utilisateur effacé dans des fichiers binaires (segments Kafka, WAL
PostgreSQL, fichiers de table), là où erased_scan.py (requêtes SQL et lecture Kafka) ne voit rien.

L'identifiant brut n'est plus connu après l'effacement : on extrait chaque suite maximale de caractères
[A-Za-z0-9_-] d'au moins 8 caractères, ainsi que ses variantes privées de 1 ou 2 caractères à chaque bout
(un octet d'en-tête binaire peut être alphanumérique), on la pseudonymise avec la clé HMAC de Silver et on la compare
à ops.erased_users. N'affiche que des comptages.

Le fichier est lu sur l'entrée standard (les fichiers sont dans d'autres conteneurs) :
  docker compose exec -T kafka cat <segment> | \
    docker compose exec -T spark-master python3 /opt/tests/checks/erased_bytes_scan.py --label <nom>
"""
import argparse
import re
import sys

sys.path.insert(0, "/opt/trustreview")
from common.ops import erased_pseudo_ids  # noqa: E402
from common.pii import hmac_key, pseudonymise_py  # noqa: E402

RUN = re.compile(rb"[A-Za-z0-9_\-]{8,}")


def candidates(run: bytes):
    n = len(run)
    for a in range(3):
        for b in range(3):
            if n - a - b >= 8:
                yield run[a:n - b]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--label", required=True)
    args = ap.parse_args()
    erased = set(erased_pseudo_ids())
    key = hmac_key()
    data = sys.stdin.buffer.read()
    runs = set(RUN.findall(data))
    found = set()
    for run in runs:
        for c in candidates(run):
            if pseudonymise_py(c.decode("ascii"), key) in erased:
                found.add(c)
                break
    hits = sum(data.count(c) for c in found)
    print("OCTETS", args.label, len(data), "SUITES", len(runs), "OCCURRENCES_EFFACE", hits, flush=True)


if __name__ == "__main__":
    main()

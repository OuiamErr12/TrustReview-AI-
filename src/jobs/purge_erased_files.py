"""Retire des fichiers sources les avis des utilisateurs effacés (ops.erased_users).

Fichiers traités (avis Amazon, seuls fichiers qui portent un user_id) :
  /data/landing/amazon/reviews/*.jsonl.gz, /data/replay/amazon/*.jsonl.gz,
  /data/sample/amazon/reviews/*.jsonl.gz, /data/sample/replay/amazon/*.jsonl.gz
Les métadonnées produits et le Fake Reviews Dataset n'ont pas d'identifiant d'utilisateur.

Chaque fichier modifié est réécrit de façon atomique (fichier .part puis remplacement). Dans le registre
ops.ingested_files, l'empreinte SHA-256, la taille et le nombre de lignes du fichier sont mis à jour : sans
cela, `make load-full` prendrait le fichier réécrit pour un nouveau fichier et le rechargerait en entier.
Rejouable : une 2e exécution ne modifie rien.

Usage : docker compose exec -T spark-master python3 /opt/trustreview/jobs/purge_erased_files.py [--dry-run]
"""
import argparse
import glob
import hashlib
import json
import os
import sys

sys.path.insert(0, "/opt/trustreview")
from common.erased_filter import filter_jsonl_gz, hmac_key_from_env_or_file  # noqa: E402
from common.ops import erased_pseudo_ids, ops_conn  # noqa: E402

PATTERNS = ["/data/landing/amazon/reviews/*.jsonl.gz", "/data/replay/amazon/*.jsonl.gz",
            "/data/sample/amazon/reviews/*.jsonl.gz", "/data/sample/replay/amazon/*.jsonl.gz"]


def sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true", help="compte seulement, ne réécrit rien")
    a = ap.parse_args()
    erased = set(erased_pseudo_ids())
    key = hmac_key_from_env_or_file()
    print(f"UTILISATEURS EFFACES {len(erased)}", flush=True)
    report = {}
    for path in sorted(p for pat in PATTERNS for p in glob.glob(pat)):
        part = path + ".part"
        old_sha = sha256_file(path)
        kept, removed = filter_jsonl_gz(path, part, erased, key)
        if removed == 0 or a.dry_run:
            os.remove(part)
            report[path] = {"kept": kept, "removed": removed, "rewritten": False}
            continue
        os.replace(part, path)
        new_sha = sha256_file(path)
        with ops_conn() as c, c.cursor() as cur:
            cur.execute("UPDATE ops.ingested_files SET file_sha256=%s, file_bytes=%s, file_records=%s "
                        "WHERE file_path=%s AND file_sha256=%s", (new_sha, os.path.getsize(path), kept, path, old_sha))
            registry = cur.rowcount
        report[path] = {"kept": kept, "removed": removed, "rewritten": True, "registry_rows_updated": registry}
    for p, r in report.items():
        print("FICHIER", p, json.dumps(r), flush=True)
    print("TOTAL_RETIRE", sum(r["removed"] for r in report.values()), flush=True)


if __name__ == "__main__":
    main()

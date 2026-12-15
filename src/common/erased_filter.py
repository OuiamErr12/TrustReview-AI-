"""Filtre des utilisateurs effacés dans les fichiers sources (droit à l'effacement, § 9.5).

Python pur (ni Spark ni psycopg2) : utilisé par les scripts de l'hôte (scripts/sample_amazon.py,
scripts/seed_sample.py) et par le job src/jobs/purge_erased_files.py dans les conteneurs.

Une ligne d'avis Amazon est retirée si HMAC-SHA256(user_id, clé) figure dans ops.erased_users. Le calcul
est identique à common.pii.pseudonymise_py (vérifié par tests/unit/test_erasure.py). Aucune fonction
n'affiche ni ne renvoie d'identifiant brut.
"""
import gzip
import hashlib
import hmac
import os
import re
import subprocess

USER_ID_RE = re.compile(rb'"user_id":\s*"([^"]*)"')
ERASED_SQL = "SELECT user_pseudo_id FROM ops.erased_users"


def pseudo(value: str, key: bytes) -> str:
    return hmac.new(key, value.encode("utf-8"), hashlib.sha256).hexdigest()


def line_is_erased(line: bytes, erased: set, key: bytes) -> bool:
    """Vrai si la ligne JSON porte un user_id dont le pseudonyme est effacé. Une ligne illisible sans
    user_id (ligne tronquée exprès dans l'échantillon) est gardée."""
    if not erased:
        return False
    m = USER_ID_RE.search(line)
    return bool(m) and pseudo(m.group(1).decode("utf-8", "replace"), key) in erased


def filter_jsonl_gz(src: str, dst: str, erased: set, key: bytes) -> tuple[int, int]:
    """Copie src (jsonl.gz) vers dst sans les lignes effacées ; renvoie (gardées, retirées)."""
    kept = removed = 0
    with gzip.open(src, "rb") as fi, gzip.open(dst, "wb") as fo:
        for line in fi:
            if line_is_erased(line, erased, key):
                removed += 1
            else:
                fo.write(line)
                kept += 1
    return kept, removed


def hmac_key_from_env_or_file(env_file: str = ".env") -> bytes:
    """Clé HMAC : variable d'environnement (conteneurs) ou fichier .env (hôte). Jamais affichée."""
    key = os.environ.get("PSEUDONYMISATION_HMAC_KEY")
    if not key and os.path.exists(env_file):
        with open(env_file, encoding="utf-8") as f:
            for raw in f:
                k, sep, v = raw.strip().partition("=")
                if sep and k.strip() == "PSEUDONYMISATION_HMAC_KEY":
                    key = v.strip().strip('"').strip("'")
    if not key or key == "change-me":
        raise SystemExit("PSEUDONYMISATION_HMAC_KEY absente ou non renseignée (.env)")
    return key.encode("utf-8")


def erased_pseudo_ids_via_docker() -> set:
    """Liste de blocage lue depuis l'hôte par `docker compose exec postgres psql`.

    - conteneur postgres absent ou arrêté (installation neuve, avant make up-core) : ensemble vide, avec un
      avertissement ; aucune demande d'effacement ne peut exister sans la base ops ;
    - table ops.erased_users absente : ensemble vide (aucun effacement encore fait) ;
    - toute autre erreur : arrêt, pour ne jamais produire un fichier non filtré sans le savoir."""
    try:
        r = subprocess.run(["docker", "compose", "exec", "-T", "postgres", "psql", "-U", "postgres", "-d", "ops",
                            "-tAc", ERASED_SQL], capture_output=True, text=True, timeout=60)
    except (FileNotFoundError, subprocess.TimeoutExpired):
        print("AVERTISSEMENT : docker indisponible, liste des utilisateurs effacés non lue (aucun filtre)")
        return set()
    if r.returncode == 0:
        return {x.strip() for x in r.stdout.splitlines() if x.strip()}
    err = (r.stderr or "").lower()
    if "does not exist" in err and "erased_users" in err:
        return set()
    if "is not running" in err or "no such service" in err or "not running" in err:
        print("AVERTISSEMENT : conteneur postgres arrêté, liste des utilisateurs effacés non lue (aucun filtre)")
        return set()
    raise SystemExit(f"Lecture de ops.erased_users impossible : {r.stderr.strip()[:300]}")

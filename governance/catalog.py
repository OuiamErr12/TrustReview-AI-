"""Catalogue léger du Lakehouse : lit le Hive Metastore via Spark SQL et écrit governance/catalogue.md.

OpenMetadata n'est pas déployé : la plateforme tourne déjà près de la limite mémoire Docker
(12 Go demandés, souvent moins en pratique). Un script qui lit SHOW TABLES / DESCRIBE /
TBLPROPERTIES suffit pour le dictionnaire du projet, sans ajouter de service.

Usage (dans spark-master) :
  python3 /opt/governance/catalog.py
"""
from __future__ import annotations

import os
from datetime import datetime, timezone

from pyspark.sql import SparkSession

OUT = os.environ.get("CATALOG_OUT", "/opt/governance/catalogue.md")
DATABASES = ("bronze", "silver", "gold")

PII_HINTS = {
    "bronze": "raw",
    "silver": "pseudonymised",
    "gold": "pseudonymised",
}
OWNERS = {"bronze": "ingenieur_donnees", "silver": "ingenieur_donnees", "gold": "analyste_metier"}
FREQ = {
    "bronze": "continu (streaming CDC) ou batch fichiers",
    "silver": "micro-lot 5 s et batch",
    "gold": "micro-lot 5 s (fait) ; agrégats et cube au batch",
}


def spark_session() -> SparkSession:
    spark = (SparkSession.builder.appName("trustreview-catalog").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return spark


def table_comment(spark: SparkSession, table: str) -> str:
    rows = spark.sql(f"DESCRIBE TABLE EXTENDED {table}").collect()
    for r in rows:
        if (r.col_name or "").strip() == "Comment":
            return (r.data_type or "").strip()
    return ""


def table_props(spark: SparkSession, table: str) -> dict:
    props = {}
    try:
        for r in spark.sql(f"SHOW TBLPROPERTIES {table}").collect():
            props[r.key] = r.value
    except Exception:
        pass
    return props


def columns(spark: SparkSession, table: str) -> list[tuple[str, str, str]]:
    out = []
    for r in spark.sql(f"DESCRIBE TABLE {table}").collect():
        name = (r.col_name or "").strip()
        if not name or name.startswith("#"):
            break
        out.append((name, r.data_type or "", r.comment or ""))
    return out


def pii_of(layer: str, table: str, props: dict, cols: list[tuple[str, str, str]]) -> str:
    if props.get("contains_pii"):
        return props["contains_pii"]
    names = {c[0] for c in cols}
    if layer == "bronze":
        return "raw"
    if "user_pseudo_id" in names or "user_id" in names:
        return "pseudonymised" if "user_pseudo_id" in names else "raw"
    if table.endswith("labelled_reviews") or table.endswith("products") or "dim_" in table or table.endswith("cube_reviews"):
        return "no"
    return PII_HINTS.get(layer, "no")


def main() -> None:
    spark = spark_session()
    lines = [
        "# Catalogue des tables TrustReview",
        "",
        f"Généré le {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')} par `governance/catalog.py`.",
        "",
        "Catalogue léger adossé au Hive Metastore. OpenMetadata n'est pas utilisé : il demanderait",
        "plusieurs Gio de RAM supplémentaires alors que Docker est déjà dimensionné au plus juste",
        "pour Spark, Kafka et PostgreSQL. Le Metastore contient déjà le schéma, les commentaires",
        "et les propriétés de tables ; ce script les rend lisibles.",
        "",
        "## Lignage",
        "",
        "```mermaid",
        "flowchart LR",
        "  amazon[Amazon Reviews 2023] --> bronzeF[bronze.amazon_*_raw]",
        "  fake[Fake Reviews Dataset] --> bronzeL[bronze.fake_reviews_raw]",
        "  shop[PostgreSQL shop] --> kafka[Kafka Debezium]",
        "  kafka --> bronzeC[bronze.cdc_*]",
        "  bronzeF --> silver[silver.reviews / products / labelled]",
        "  bronzeL --> silver",
        "  bronzeC --> silver",
        "  silver --> gold[gold.fact_review + dimensions]",
        "  gold --> cube[gold.agg_* + cube_reviews]",
        "  silver --> ml[MLflow trustreview-classifier]",
        "  ml --> gold",
        "  cube --> ss[Dashboard Superset]",
        "  gold --> ss",
        "```",
        "",
        "Chaîne texte : sources fichiers et boutique → Bronze → Silver (pseudonymisation, quarantaine)",
        "→ Gold (étoile, règles, prédictions) → ML (champion) → agrégats / cube → dashboard Superset.",
        "",
    ]

    missing_pii = []
    for db in DATABASES:
        spark.sql(f"CREATE DATABASE IF NOT EXISTS {db}")
        tables = [r.tableName for r in spark.sql(f"SHOW TABLES IN {db}").collect() if not r.isTemporary]
        lines += [f"## Base `{db}`", ""]
        if not tables:
            lines += ["_Aucune table._", ""]
            continue
        for name in sorted(tables):
            full = f"{db}.{name}"
            props = table_props(spark, full)
            cols = columns(spark, full)
            comment = table_comment(spark, full) or props.get("comment", "")
            pii = pii_of(db, full, props, cols)
            owner = props.get("owner", OWNERS[db])
            freq = props.get("update_frequency", FREQ[db])
            if pii in ("raw", "pseudonymised"):
                missing_pii.append(full)
            lines += [
                f"### `{full}`",
                "",
                f"- Couche : `{props.get('layer', db)}`",
                f"- Description : {comment or '—'}",
                f"- Propriétaire : `{owner}`",
                f"- contains_pii : `{pii}`",
                f"- Fréquence de mise à jour : {freq}",
                "",
                "| Colonne | Type | Commentaire |",
                "| --- | --- | --- |",
            ]
            for col, typ, cmt in cols:
                lines.append(f"| `{col}` | `{typ}` | {cmt or '—'} |")
            lines.append("")

    lines += [
        "## Tables contenant des données personnelles",
        "",
        "Une donnée pseudonymisée reste une donnée personnelle au sens du RGPD.",
        "",
    ]
    for t in missing_pii:
        lines.append(f"- `{t}`")
    lines += [
        "",
        "Bronze conserve le JSON d'origine (`_raw`), donc les identifiants en clair.",
        "Silver et Gold n'exposent que `user_pseudo_id` (HMAC-SHA256).",
        "",
    ]

    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")
    print(f"CATALOGUE {OUT}")
    spark.stop()


if __name__ == "__main__":
    main()

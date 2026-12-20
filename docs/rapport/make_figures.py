#!/usr/bin/env python3
"""Génère les schémas du rapport TrustReview AI."""
from __future__ import annotations

import subprocess
from pathlib import Path

import matplotlib.pyplot as plt
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch

OUT = Path(__file__).resolve().parent / "figures"
OUT.mkdir(parents=True, exist_ok=True)

GRAPH = r'''
digraph {name} {{
  graph [fontname="Helvetica", bgcolor="white", pad="0.3", ranksep="{ranksep}", nodesep="0.35", splines=ortho];
  node  [fontname="Helvetica", fontsize=11, shape=box, style="rounded,filled", color="#1A7A6E", fillcolor="#E7F6F3", fontcolor="#0C1626", margin="0.12,0.08"];
  edge  [fontname="Helvetica", fontsize=9, color="#5B6775", arrowsize=0.7];
  {body}
}}
'''


def render(name: str, body: str, ranksep: str = "0.45", fontsize: str = "11") -> Path:
    src = OUT / f"{name}.dot"
    png = OUT / f"{name}.png"
    graph = GRAPH.replace('fontsize=11', f'fontsize={fontsize}')
    src.write_text(graph.format(name=name, body=body, ranksep=ranksep), encoding="utf-8")
    subprocess.run(["dot", "-Tpng", "-Gdpi=170", str(src), "-o", str(png)], check=True)
    return png


def _box(ax, x, y, w, h, text, fc, ec):
    ax.add_patch(
        FancyBboxPatch(
            (x, y),
            w,
            h,
            boxstyle="round,pad=0.02,rounding_size=0.08",
            facecolor=fc,
            edgecolor=ec,
            linewidth=1.4,
        )
    )
    ax.text(x + w / 2, y + h / 2, text, ha="center", va="center", fontsize=9, color="#0C1626")


def _arrow(ax, x1, y1, x2, y2, dashed=False):
    ax.add_patch(
        FancyArrowPatch(
            (x1, y1),
            (x2, y2),
            arrowstyle="-|>",
            mutation_scale=11,
            linewidth=1.2,
            color="#5B6775",
            linestyle="--" if dashed else "-",
            shrinkA=0,
            shrinkB=0,
        )
    )


def _poly(ax, points, dashed=False):
    xs, ys = zip(*points)
    ax.plot(xs[:-1], ys[:-1], color="#5B6775", lw=1.2, ls="--" if dashed else "-", solid_capstyle="round")
    _arrow(ax, points[-2][0], points[-2][1], points[-1][0], points[-1][1], dashed=dashed)


def draw_architecture() -> Path:
    fig, ax = plt.subplots(figsize=(12.2, 8.4), dpi=160)
    ax.set_xlim(0, 12.2)
    ax.set_ylim(0, 8.4)
    ax.axis("off")
    fig.patch.set_facecolor("white")

    bands = [
        (0.25, 6.55, 11.7, 1.6, "1. Sources"),
        (0.25, 4.75, 11.7, 1.55, "2. Couche vitesse"),
        (0.25, 2.85, 11.7, 1.65, "3. Lakehouse Delta + Hive Metastore"),
        (0.25, 0.25, 11.7, 2.35, "4. Restitution, MLOps, supervision"),
    ]
    for x, y, w, h, title in bands:
        ax.add_patch(
            FancyBboxPatch(
                (x, y),
                w,
                h,
                boxstyle="round,pad=0.02,rounding_size=0.08",
                facecolor="#F8FBFC",
                edgecolor="#D5DEE3",
                linewidth=1.1,
            )
        )
        ax.text(x + w - 0.18, y + h - 0.22, title, fontsize=10, color="#1A7A6E", fontweight="bold", ha="right")

    teal, navy, bronze = "#E7F6F3", "#E8EEF5", "#F4E8D4"
    _box(ax, 0.5, 6.75, 2.4, 0.85, "Amazon Reviews 2023\nJSONL.gz", teal, "#1A7A6E")
    _box(ax, 3.15, 6.75, 2.5, 0.85, "Fake Reviews Dataset\nCSV étiqueté", teal, "#1A7A6E")
    _box(ax, 5.9, 6.75, 2.3, 0.85, "Générateur Python", teal, "#1A7A6E")
    _box(ax, 8.5, 6.75, 3.1, 0.85, "PostgreSQL shop\nproduits, avis, décisions", navy, "#3D5A80")

    _box(ax, 0.5, 4.95, 2.5, 0.85, "Debezium\nKafka Connect", teal, "#1A7A6E")
    _box(ax, 3.5, 4.95, 2.5, 0.85, "Kafka\n3 topics, 7 jours", teal, "#1A7A6E")
    _box(ax, 6.5, 4.95, 2.8, 0.85, "Spark Structured\nStreaming", teal, "#1A7A6E")
    _box(ax, 9.6, 4.95, 2.0, 0.85, "Airflow\nbatch", "#F4F7F8", "#5B6775")

    _box(ax, 0.7, 3.1, 3.2, 0.95, "Bronze\nbrut, ajout seul", bronze, "#A67C52")
    _box(ax, 4.5, 3.1, 3.2, 0.95, "Silver\nnettoyé, GX, HMAC", navy, "#3D5A80")
    _box(ax, 8.3, 3.1, 3.2, 0.95, "Gold\nétoile, cube, scores", teal, "#1A7A6E")

    _box(ax, 0.5, 0.55, 2.3, 0.9, "MLflow\nchampion v1", teal, "#1A7A6E")
    _box(ax, 3.05, 0.55, 2.2, 0.9, "Spark Thrift", teal, "#1A7A6E")
    _box(ax, 5.5, 0.55, 2.3, 0.9, "Superset\ndashboard métier", teal, "#1A7A6E")
    _box(ax, 8.05, 0.55, 1.9, 0.9, "PostgreSQL ops\nstream_metrics", teal, "#1A7A6E")
    _box(ax, 10.15, 0.55, 1.5, 0.9, "Grafana\nsupervision", teal, "#1A7A6E")

    _arrow(ax, 8.2, 7.17, 8.5, 7.17)
    _poly(ax, [(10.05, 6.75), (10.05, 6.38), (1.75, 6.38), (1.75, 5.80)])
    _arrow(ax, 3.0, 5.37, 3.5, 5.37)
    _arrow(ax, 6.0, 5.37, 6.5, 5.37)
    _poly(ax, [(1.70, 6.75), (1.70, 6.50), (3.25, 6.50), (3.25, 4.28), (1.90, 4.28), (1.90, 4.05)])
    _poly(ax, [(4.40, 6.75), (4.40, 6.50), (6.25, 6.50), (6.25, 4.28), (2.50, 4.28), (2.50, 4.05)])
    _poly(ax, [(7.90, 4.95), (7.90, 4.42), (3.10, 4.42), (3.10, 4.05)])
    _arrow(ax, 3.9, 3.57, 4.5, 3.57)
    _arrow(ax, 7.7, 3.57, 8.3, 3.57)
    _poly(ax, [(9.90, 3.10), (9.90, 2.55), (4.15, 2.55), (4.15, 1.45)])
    _arrow(ax, 5.25, 1.00, 5.50, 1.00)
    _arrow(ax, 9.95, 1.00, 10.15, 1.00)
    _poly(ax, [(7.90, 4.95), (7.90, 2.55), (9.00, 2.55), (9.00, 1.45)])
    _poly(ax, [(1.65, 1.45), (1.65, 2.55), (9.30, 2.55), (9.30, 3.10)])
    _poly(ax, [(10.60, 4.95), (10.60, 4.40), (2.30, 4.40), (2.30, 4.05)], dashed=True)
    _poly(ax, [(10.60, 4.95), (10.60, 4.55), (6.10, 4.55), (6.10, 4.05)], dashed=True)
    _poly(ax, [(10.60, 4.95), (10.60, 4.05)], dashed=True)

    dest = OUT / "architecture.png"
    fig.savefig(dest, bbox_inches="tight", facecolor="white")
    plt.close(fig)
    return dest


def main() -> None:
    draw_architecture()
    render(
        "cdc",
        r'''
        rankdir=LR;
        insert [label="INSERT avis\nPostgreSQL shop"];
        wal [label="WAL logique"];
        dbz [label="Debezium"];
        k1 [label="shop.public.reviews"];
        k2 [label="shop.public.products"];
        k3 [label="shop.public.moderation_decisions"];
        s1 [label="Streaming\nKafka → Bronze"];
        bronze [label="bronze.cdc_*", fillcolor="#F4E8D4", color="#A67C52"];
        s2 [label="Aval\nSilver + scoring"];
        gold [label="gold.fact_review\n+ predictions"];
        metrics [label="ops.stream_metrics"];
        insert -> wal -> dbz;
        dbz -> k1; dbz -> k2; dbz -> k3;
        k1 -> s1; k2 -> s1; k3 -> s1;
        s1 -> bronze -> s2 -> gold;
        s1 -> metrics; s2 -> metrics;
        ''',
    )

    render(
        "medaillon",
        r'''
        rankdir=LR;
        bronze [label="BRONZE\n\namazon_reviews_raw\namazon_meta_raw\nfake_reviews_raw\ncdc_reviews / products / moderation\n\n_raw conservé\najout seul", fillcolor="#F4E8D4", color="#A67C52"];
        silver [label="SILVER\n\nreviews\nproducts\nlabelled_reviews\nmoderation_decisions\nquarantine\n\nMERGE, HMAC, GX", fillcolor="#E8EEF5", color="#3D5A80"];
        gold [label="GOLD\n\nfact_review + 5 dimensions\nfeatures_reviews\nreview_predictions\nagg_* + cube_reviews\n\nrègles R1–R3 + ML", fillcolor="#E7F6F3"];
        bronze -> silver [label="typage, dédoublonnage\npseudonymisation"];
        silver -> gold [label="étoile, features\nrègles, scoring"];
        ''',
        "0.6",
    )

    render(
        "etoile",
        r'''
        rankdir=TB;
        fact [label="gold.fact_review\nreview_id PK\ndate_key, product_key, category_key\nrating, status_key\nuser_pseudo_id, p_suspect\nis_suspect, flags R1–R3\nsource_system, model_version", fillcolor="#E7F6F3"];
        ddate [label="dim_date\ndate_key PK\nyear, month, week"];
        dprod [label="dim_product\nproduct_key PK\ntitle, store, price"];
        dcat [label="dim_category\ncategory_key PK\nmain_category"];
        drate [label="dim_rating\nrating PK\nrating_label"];
        dstat [label="dim_status\nstatus_key PK\npredicted_status\nmoderation_status"];
        ddate -> fact; dprod -> fact; dcat -> fact; drate -> fact; dstat -> fact;
        {rank=same; ddate; dprod; dcat; drate; dstat;}
        ''',
        "0.55",
    )

    render(
        "lignage",
        r'''
        rankdir=LR;
        a [label="Amazon 2023"];
        f [label="Fake Reviews"];
        shop [label="Boutique PostgreSQL"];
        bf [label="bronze.amazon_*"];
        bl [label="bronze.fake_*"];
        bc [label="bronze.cdc_*"];
        silver [label="silver.reviews\nlabelled_reviews"];
        ml [label="MLflow champion"];
        gold [label="gold.fact_review"];
        cube [label="agg_* + cube"];
        ss [label="Superset"];
        a -> bf; f -> bl; shop -> bc;
        bf -> silver; bl -> silver; bc -> silver;
        silver -> gold; silver -> ml; ml -> gold;
        gold -> cube -> ss; gold -> ss;
        ''',
    )

    render(
        "ml_pipeline",
        r'''
        rankdir=TB;
        lab [label="silver.labelled_reviews\n40 391 avis"];
        split [label="Split 70/15/15\nstratifié, graine 42"];
        pipe [label="Pipeline MLlib\nTF-IDF + style + catégorie"];
        models [label="LR / NB / RF\n+ références"];
        val [label="Validation\nchoix F1 + seuil 0,48"];
        test [label="Test unique\n6 066 avis"];
        reg [label="MLflow Registry\nchampion v1"];
        score [label="Scoring batch\net streaming"];
        {rank=same; lab; split; pipe; models;}
        {rank=same; val; test; reg; score;}
        lab -> split -> pipe -> models;
        models -> val -> test -> reg -> score;
        ''',
        "0.55",
        "13",
    )

    render(
        "acces",
        r'''
        rankdir=LR;
        subgraph cluster_users {
          label="Comptes"; color="#D5DEE3"; style="rounded";
          deb [label="debezium"];
          mod [label="moderator"];
          gro [label="grafana_ro"];
          spark [label="jobs Spark"];
          ss [label="Superset"];
        }
        shop [label="PostgreSQL shop", fillcolor="#E8EEF5", color="#3D5A80"];
        ops [label="PostgreSQL ops"];
        bronze [label="Bronze / Silver", fillcolor="#F4E8D4", color="#A67C52"];
        gold [label="Gold", fillcolor="#E7F6F3"];
        deb -> shop [label="SELECT + REPLICATION"];
        mod -> shop [label="file + décisions"];
        gro -> ops [label="SELECT seulement"];
        spark -> bronze; spark -> gold;
        ss -> gold [label="Thrift, lecture"];
        ''',
    )
    print("figures written to", OUT)


if __name__ == "__main__":
    main()

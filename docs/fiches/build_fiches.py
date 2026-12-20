#!/usr/bin/env python3
"""Génère les deux fiches de contribution individuelle TrustReview AI."""
from __future__ import annotations

from pathlib import Path

from docx import Document
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.shared import Cm, Pt, RGBColor

ROOT = Path(__file__).resolve().parent
NAVY = RGBColor(0x0C, 0x16, 0x26)
TEAL = RGBColor(0x1A, 0x7A, 0x6E)
MUTED = RGBColor(0x5B, 0x67, 0x75)


def set_run_font(run, name="Calibri", size=11, bold=False, color=None, italic=False):
    run.font.name = name
    run._element.rPr.rFonts.set(qn("w:eastAsia"), name)
    run.font.size = Pt(size)
    run.bold = bold
    run.italic = italic
    if color is not None:
        run.font.color.rgb = color


def shade(cell, hex_color: str) -> None:
    tc = cell._tc
    tcPr = tc.get_or_add_tcPr()
    shd = OxmlElement("w:shd")
    shd.set(qn("w:fill"), hex_color)
    shd.set(qn("w:val"), "clear")
    tcPr.append(shd)


def setup(doc: Document) -> None:
    section = doc.sections[0]
    section.page_width = Cm(21.0)
    section.page_height = Cm(29.7)
    section.left_margin = Cm(1.8)
    section.right_margin = Cm(1.8)
    section.top_margin = Cm(1.6)
    section.bottom_margin = Cm(1.6)
    style = doc.styles["Normal"]
    style.font.name = "Calibri"
    style.font.size = Pt(11)
    style.font.color.rgb = NAVY
    style.paragraph_format.space_after = Pt(6)
    style.paragraph_format.line_spacing = 1.08


def h1(doc, text):
    p = doc.add_paragraph()
    p.alignment = WD_ALIGN_PARAGRAPH.CENTER
    r = p.add_run(text)
    set_run_font(r, size=18, bold=True, color=NAVY)


def h2(doc, text):
    p = doc.add_paragraph()
    r = p.add_run(text)
    set_run_font(r, size=13, bold=True, color=TEAL)
    p.paragraph_format.space_before = Pt(10)


def para(doc, text, *, italic=False, bold=False, size=11, center=False):
    p = doc.add_paragraph()
    p.alignment = WD_ALIGN_PARAGRAPH.CENTER if center else WD_ALIGN_PARAGRAPH.JUSTIFY
    r = p.add_run(text)
    set_run_font(r, size=size, bold=bold, italic=italic, color=NAVY)
    return p


def bullets(doc, items):
    for item in items:
        p = doc.add_paragraph(style="List Bullet")
        p.paragraph_format.space_after = Pt(2)
        r = p.add_run(item)
        set_run_font(r, size=10)


def table(doc, rows):
    t = doc.add_table(rows=len(rows), cols=len(rows[0]))
    t.style = "Table Grid"
    for i, row in enumerate(rows):
        for j, val in enumerate(row):
            cell = t.cell(i, j)
            cell.text = ""
            p = cell.paragraphs[0]
            run = p.add_run(val)
            set_run_font(run, size=9, bold=(i == 0), color=RGBColor(0xFF, 0xFF, 0xFF) if i == 0 else NAVY)
            if i == 0:
                shade(cell, "0C1626")
            elif i % 2 == 0:
                shade(cell, "F4F7F8")
    doc.add_paragraph()
    return t


def cover_block(doc, name: str, role: str) -> None:
    p = doc.add_paragraph()
    p.alignment = WD_ALIGN_PARAGRAPH.CENTER
    r = p.add_run("PROJET PROCESSUS DÉCISIONNEL BIG DATA")
    set_run_font(r, size=11, bold=True, color=TEAL)
    h1(doc, "Fiche de contribution individuelle")
    para(doc, "TrustReview AI", bold=True, size=14, center=True)
    para(doc, name, bold=True, size=13, center=True)
    para(doc, role, size=11, center=True)
    para(doc, "Décembre 2026  ·  Dépôt : https://github.com/OuiamErr12/TrustReview-AI-", size=10, center=True)
    para(
        doc,
        "Cette fiche suit le § 13.4 du cahier des charges. Elle liste uniquement qui a fait quoi. "
        "L’énoncé demandait un trinôme ; le travail a été réalisé par deux membres. "
        "Aucun troisième nom n’est inventé.",
        italic=True,
        size=10,
    )


def fiche_ouiam() -> Path:
    doc = Document()
    setup(doc)
    cover_block(
        doc,
        "Ouiam Erreyyadi",
        "Rôle : ingestion, Lakehouse, qualité, analytics, machine learning et mesures RGPD",
    )

    h2(doc, "1. Répartition du travail en deux")
    table(
        doc,
        [
            ["Ouiam Erreyyadi", "Wiam Raoub"],
            ["Infrastructure Docker et Compose", "DAG Airflow"],
            ["Ingestion fichiers et échantillon Amazon", "Dashboard Superset"],
            ["CDC : PostgreSQL, Debezium, Kafka", "Dashboard Grafana et alertes"],
            ["Bronze, Silver, Gold", "Métriques de flux pour Grafana"],
            ["Great Expectations et quarantaine", "Rôles et droits d’accès"],
            ["Streaming Spark", "Catalogue et dictionnaire de données"],
            ["Cube Spark SQL et règles R1–R3", "Test de bout en bout make e2e"],
            ["Machine learning MLlib et MLflow", "docs/resultats_ml.md"],
            ["Droit à l’effacement", "Rapport, présentation, démo, fiches"],
            ["Mesures, cahier des charges, passation", "Vérification de Superset, Grafana, Airflow"],
        ],
    )

    h2(doc, "2. Identité et rôle")
    table(
        doc,
        [
            ["Rubrique", "Contenu"],
            ["Nom", "Ouiam Erreyyadi"],
            ["Compte Git", "Ouiam Erreyyadi <erreyyadiouiam1@gmail.com>"],
            ["Rôle dans l’équipe", "Membre 1 et membre 2 du découpage initial : ingestion, Lakehouse, qualité, cube, ML"],
            ["Binôme", "Travail réalisé avec Wiam Raoub"],
            ["Dépôt", "https://github.com/OuiamErr12/TrustReview-AI-  ·  branche main"],
        ],
    )
    para(
        doc,
        "Ouiam a construit le socle de TrustReview AI : infrastructure Docker, ingestion fichiers et CDC, "
        "médaillon Bronze / Silver / Gold, Great Expectations, streaming, cube Spark SQL, modèles MLlib, "
        "MLflow et droit à l’effacement. Elle a aussi rédigé le cahier des charges, les mesures et la passation.",
    )

    h2(doc, "3. Composants réalisés")
    table(
        doc,
        [
            ["Bloc", "Chemins dans le dépôt"],
            ["Cadrage", "docs/enonce_prof.md, docs/cahier_des_charges.md, docs/avancement.md, docs/mesures.md, docs/passation_wiam.md"],
            ["Infrastructure", "docker-compose.yml, Makefile, docker/, .env.example, monitoring/prometheus.yml, monitoring/blackbox.yml"],
            ["Données", "scripts de téléchargement et d’échantillonnage, data/sample/, generator/"],
            ["CDC", "schéma PostgreSQL shop, connect/debezium-shop.json, src/jobs/stream_reviews.py (version initiale)"],
            ["Lakehouse", "src/jobs/bronze_files.py, src/jobs/silver_batch.py, src/jobs/gold_build.py, sql/ddl/, src/common/"],
            ["Qualité", "quality/gx/, src/jobs/gx_validate.py"],
            ["Analytics", "sql/cube/, règles R1–R3, étoile Gold, agrégats"],
            ["ML / MLOps", "src/ml/, entraînement, scoring batch et streaming, registry trustreview-classifier"],
            ["RGPD", "src/common/pii.py, src/jobs/erase_user.py, tests/checks d’effacement"],
            ["Tests", "tests/unit/, tests/smoke/, tests/checks de cohérence Gold"],
        ],
    )

    h2(doc, "4. Preuves")
    para(
        doc,
        "Les preuves sont les fichiers du dépôt et le fonctionnement de la plateforme. "
        "Aucune pull request n’a été ouverte. Le détail des composants est dans le tableau ci-dessus.",
        size=10,
    )
    bullets(
        doc,
        [
            "Dépôt : https://github.com/OuiamErr12/TrustReview-AI-",
            "Mesures : docs/mesures.md",
            "Avancement des phases 1 à 7 : docs/avancement.md",
            "Passation : docs/passation_wiam.md",
        ],
    )

    h2(doc, "5. Difficultés et solutions")
    bullets(
        doc,
        [
            "Mémoire et disque limités : profils Compose, arrêt du streaming pendant l’entraînement, échantillon Amazon d’environ 1 million d’avis.",
            "Latence Gold : le trajet insertion → Gold a été mesuré à 192,2 s, au-dessus de la cible de 30 s ; la limite est documentée.",
            "Modèle invisible des exécuteurs : le champion MLflow est téléchargé dans le volume partagé du Lakehouse.",
            "Effacement : restes possibles dans un segment Kafka actif ou dans le WAL retenu par Debezium ; ces restes sont documentés.",
            "Échantillon d’environ 1 avis sur 50 : les seuils p99 de R1/R2 tombent à 1 ; ce n’est pas transposable tel quel.",
        ],
    )

    h2(doc, "6. Contributions aux parties de l’autre membre")
    bullets(
        doc,
        [
            "Rédaction de docs/passation_wiam.md pour transmettre l’état des phases 1 à 7.",
            "Mise en place initiale de docker-compose, Prometheus, images Airflow et Superset, ensuite reprises par Wiam.",
            "Contrats d’interface Silver / Gold / scoring utilisés ensuite par les dashboards et les DAG.",
            "Documentation des mesures ML, reprise et reformulée par Wiam dans docs/resultats_ml.md.",
        ],
    )

    out = ROOT / "Fiche_contribution_Ouiam_Erreyyadi.docx"
    doc.save(out)
    return out


def fiche_wiam() -> Path:
    doc = Document()
    setup(doc)
    cover_block(
        doc,
        "Wiam Raoub",
        "Rôle : orchestration, visualisation, supervision, rôles, catalogue, test de bout en bout et livrables",
    )

    h2(doc, "1. Répartition du travail en deux")
    table(
        doc,
        [
            ["Ouiam Erreyyadi", "Wiam Raoub"],
            ["Infrastructure Docker et Compose", "DAG Airflow"],
            ["Ingestion fichiers et échantillon Amazon", "Dashboard Superset"],
            ["CDC : PostgreSQL, Debezium, Kafka", "Dashboard Grafana et alertes"],
            ["Bronze, Silver, Gold", "Métriques de flux pour Grafana"],
            ["Great Expectations et quarantaine", "Rôles et droits d’accès"],
            ["Streaming Spark", "Catalogue et dictionnaire de données"],
            ["Cube Spark SQL et règles R1–R3", "Test de bout en bout make e2e"],
            ["Machine learning MLlib et MLflow", "docs/resultats_ml.md"],
            ["Droit à l’effacement", "Rapport, présentation, démo, fiches"],
            ["Mesures, cahier des charges, passation", "Vérification de Superset, Grafana, Airflow"],
        ],
    )

    h2(doc, "2. Identité et rôle")
    table(
        doc,
        [
            ["Rubrique", "Contenu"],
            ["Nom", "Wiam Raoub"],
            ["Compte Git", "wiam1237 <193214611+wiam1237@users.noreply.github.com>"],
            ["Rôle dans l’équipe", "Membre 3 du découpage initial : Airflow, Superset, Grafana, catalogue, rôles"],
            ["Binôme", "Travail réalisé avec Ouiam Erreyyadi"],
            ["Dépôt", "https://github.com/OuiamErr12/TrustReview-AI-  ·  branche main"],
        ],
    )
    para(
        doc,
        "Wiam a repris le projet après la passation. Elle a livré les DAG Airflow, le dashboard Superset, "
        "le dashboard Grafana, les rôles d’accès, le catalogue de données, le test e2e et docs/resultats_ml.md. "
        "Elle a aussi branché les métriques de streaming nécessaires à Grafana.",
    )

    h2(doc, "3. Composants réalisés")
    table(
        doc,
        [
            ["Bloc", "Chemins dans le dépôt"],
            ["Orchestration", "dags/trustreview_pipeline.py, dags/trustreview_erasure.py"],
            ["Superset", "scripts/bootstrap_superset.py, superset/trustreview_dashboard.zip, docker/superset/Dockerfile"],
            ["Grafana", "monitoring/grafana/dashboards/trustreview-pipeline.json, provisioning/, alerting/alerts.yml"],
            ["Métriques de flux", "modifications de src/jobs/stream_reviews.py et src/jobs/stream_downstream.py"],
            ["Rôles", "sql/ddl/50_roles.sql, sql/ddl/51_roles_ops.sql, scripts/apply_roles.sh, tests/checks/roles_check.py, governance/roles.md"],
            ["Catalogue", "governance/catalog.py, governance/catalogue.md"],
            ["Bout en bout", "scripts/e2e.py, tests/unit/test_streaming_lifecycle.py"],
            ["Documentation", "docs/resultats_ml.md ; mises à jour de README.md, docs/passation_wiam.md, docs/mesures.md, Makefile, docker-compose.yml"],
            ["Restitution", "docs/rapport/, docs/presentation/, docs/demo/, docs/fiches/"],
        ],
    )

    h2(doc, "4. Preuves")
    para(
        doc,
        "Les preuves sont les fichiers du dépôt et les interfaces en fonctionnement. "
        "Aucune pull request n’a été ouverte. Le détail des composants est dans le tableau ci-dessus.",
        size=10,
    )
    bullets(
        doc,
        [
            "Dépôt : https://github.com/OuiamErr12/TrustReview-AI-",
            "Dashboard métier : http://localhost:8088  ·  export superset/trustreview_dashboard.zip",
            "Supervision : http://localhost:3001  ·  monitoring/grafana/dashboards/trustreview-pipeline.json",
            "Résultats ML : docs/resultats_ml.md",
            "État vérifié : docs/passation_wiam.md",
        ],
    )
    para(
        doc,
        "Limites vérifiées et écrites dans la passation : les DAG sont importés mais encore en pause ; "
        "make e2e a été validé sur une stack déjà initialisée ; Grafana affiche No data en Last 1 hour "
        "s’il n’y a pas eu d’avis dans l’heure.",
        size=10,
    )

    h2(doc, "5. Difficultés et solutions")
    bullets(
        doc,
        [
            "Dashboard Grafana d’abord introuvable : les montages de fichiers étaient vides ; Grafana a été recréé avec les profils core, bi et monitoring.",
            "Grafana en Last 1 hour affiche No data si aucun avis n’est arrivé dans l’heure ; la plage Last 24 hours fait réapparaître les courbes.",
            "Superset interroge Spark Thrift : les graphiques restent en Waiting on TrustReview Gold quelques dizaines de secondes avant d’afficher les chiffres.",
            "Airflow 2.10.5 est hors support ; les DAG sont importés, mais une exécution complète n’a pas encore été validée.",
            "Rôles : grafana_ro doit lire ops.stream_metrics sans accéder à shop ; make check-roles vérifie cette séparation.",
        ],
    )

    h2(doc, "6. Contributions aux parties de l’autre membre")
    bullets(
        doc,
        [
            "Relecture et mise à jour de docs/passation_wiam.md après vérification de Superset, Grafana, Airflow et e2e.",
            "Ajout des métriques de micro-lots dans les jobs de streaming écrits initialement par Ouiam.",
            "Rédaction de docs/resultats_ml.md à partir des mesures d’entraînement déjà produites.",
            "Contrôle des rôles et du catalogue sur le Lakehouse déjà construit.",
        ],
    )

    out = ROOT / "Fiche_contribution_Wiam_Raoub.docx"
    doc.save(out)
    return out


def main() -> None:
    ROOT.mkdir(parents=True, exist_ok=True)
    a = fiche_ouiam()
    b = fiche_wiam()
    print(f"wrote {a}")
    print(f"wrote {b}")


if __name__ == "__main__":
    main()

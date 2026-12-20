#!/usr/bin/env python3
"""Génère le rapport technique TrustReview AI."""
from __future__ import annotations

from pathlib import Path

from docx import Document
from docx.enum.text import WD_ALIGN_PARAGRAPH, WD_LINE_SPACING
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.shared import Cm, Inches, Pt, RGBColor
from PIL import Image

ROOT = Path(__file__).resolve().parent
FIG = ROOT / "figures"
SHOTS = ROOT.parent / "demo" / "frames"
CROPS = ROOT.parent / "presentation" / "crops"
OUT = ROOT / "TrustReview-AI-rapport.docx"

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
    tcPr.append(
        OxmlElement("w:shd")
    )
    tcPr[-1].set(qn("w:fill"), hex_color)
    tcPr[-1].set(qn("w:val"), "clear")


def add_page_number(paragraph) -> None:
    run = paragraph.add_run()
    fld_begin = OxmlElement("w:fldChar")
    fld_begin.set(qn("w:fldCharType"), "begin")
    instr = OxmlElement("w:instrText")
    instr.set(qn("xml:space"), "preserve")
    instr.text = " PAGE "
    fld_end = OxmlElement("w:fldChar")
    fld_end.set(qn("w:fldCharType"), "end")
    run._r.append(fld_begin)
    run._r.append(instr)
    run._r.append(fld_end)


def setup(doc: Document) -> None:
    section = doc.sections[0]
    section.page_width = Cm(21.0)
    section.page_height = Cm(29.7)
    section.left_margin = Cm(2.0)
    section.right_margin = Cm(2.0)
    section.top_margin = Cm(1.8)
    section.bottom_margin = Cm(1.8)
    footer = section.footer.paragraphs[0]
    footer.alignment = WD_ALIGN_PARAGRAPH.RIGHT
    r = footer.add_run("TrustReview AI  ·  ")
    set_run_font(r, size=9, color=MUTED)
    add_page_number(footer)
    style = doc.styles["Normal"]
    style.font.name = "Calibri"
    style.font.size = Pt(11)
    style.font.color.rgb = NAVY
    pf = style.paragraph_format
    pf.space_after = Pt(8)
    pf.line_spacing = 1.12


def h1(doc, text):
    p = doc.add_heading(text, level=1)
    for run in p.runs:
        set_run_font(run, size=16, bold=True, color=NAVY)
    return p


def h2(doc, text):
    p = doc.add_heading(text, level=2)
    for run in p.runs:
        set_run_font(run, size=13, bold=True, color=TEAL)
    return p


def para(doc, text, *, bold=False, italic=False, size=11, align="justify"):
    p = doc.add_paragraph()
    p.alignment = {
        "justify": WD_ALIGN_PARAGRAPH.JUSTIFY,
        "center": WD_ALIGN_PARAGRAPH.CENTER,
        "left": WD_ALIGN_PARAGRAPH.LEFT,
    }[align]
    p.paragraph_format.space_after = Pt(8)
    run = p.add_run(text)
    set_run_font(run, size=size, bold=bold, italic=italic)
    return p


def bullets(doc, items):
    for item in items:
        p = doc.add_paragraph(style="List Bullet")
        p.paragraph_format.space_after = Pt(3)
        run = p.add_run(item)
        set_run_font(run, size=11)


def caption(doc, text):
    p = doc.add_paragraph()
    p.alignment = WD_ALIGN_PARAGRAPH.CENTER
    p.paragraph_format.space_before = Pt(2)
    p.paragraph_format.space_after = Pt(12)
    run = p.add_run(text)
    set_run_font(run, size=9, italic=True, color=MUTED)


def add_image(doc, path: Path, width_in=6.3):
    p = doc.add_paragraph()
    p.alignment = WD_ALIGN_PARAGRAPH.CENTER
    run = p.add_run()
    run.add_picture(str(path), width=Inches(width_in))


def table(doc, rows, col_widths=None):
    t = doc.add_table(rows=len(rows), cols=len(rows[0]))
    t.style = "Table Grid"
    t.autofit = True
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


def crop_shot(src: Path, dest: Path, top=0.0, bottom=0.82, left=0.0, right=0.80):
    im = Image.open(src)
    box = (
        int(im.width * left),
        int(im.height * top),
        int(im.width * right),
        int(im.height * bottom),
    )
    im.crop(box).save(dest)


def prepare_shots() -> dict[str, Path]:
    FIG.mkdir(parents=True, exist_ok=True)
    mapping = {
        "superset_kpi": (SHOTS / "01-superset-kpis.png", 0.78, 0.78),
        "superset_cat": (SHOTS / "02-superset-categories.png", 0.78, 0.78),
        "superset_flow": (SHOTS / "04-superset-boutique.png", 0.82, 0.78),
        "grafana": (SHOTS / "06-grafana.png", 0.92, 1.0),
        "mlflow": (SHOTS / "08-mlflow-champion.png", 0.42, 1.0),
        "spark": (SHOTS / "09-spark-master.png", 0.55, 1.0),
    }
    out = {}
    for key, (src, bottom, right) in mapping.items():
        dest = FIG / f"shot_{key}.png"
        crop_shot(src, dest, bottom=bottom, right=right)
        out[key] = dest
    return out


def cover(doc: Document) -> None:
    for _ in range(3):
        doc.add_paragraph()
    p = doc.add_paragraph()
    p.alignment = WD_ALIGN_PARAGRAPH.CENTER
    r = p.add_run("PROJET PROCESSUS DÉCISIONNEL BIG DATA")
    set_run_font(r, size=12, bold=True, color=TEAL)
    p = doc.add_paragraph()
    p.alignment = WD_ALIGN_PARAGRAPH.CENTER
    r = p.add_run("TrustReview AI")
    set_run_font(r, size=32, bold=True, color=NAVY)
    p = doc.add_paragraph()
    p.alignment = WD_ALIGN_PARAGRAPH.CENTER
    r = p.add_run("Rapport technique")
    set_run_font(r, size=18, color=NAVY)
    para(
        doc,
        "Plateforme locale de détection d’avis au style suspect.\n"
        "Architecture Lambda, Delta Lake, Spark MLlib, traitement temps réel.",
        align="center",
        size=12,
    )
    para(doc, "Ouiam  ·  Wiam", align="center", bold=True, size=13)
    para(doc, "Décembre 2026", align="center", size=12)
    para(doc, "Dépôt : https://github.com/OuiamErr12/TrustReview-AI-", align="center", size=11)
    doc.add_page_break()


def toc(doc: Document) -> None:
    h1(doc, "Sommaire")
    items = [
        "1. Introduction",
        "2. Données",
        "3. Architecture",
        "4. Ingestion et Lakehouse",
        "5. Qualité des données",
        "6. Analytics",
        "7. Machine Learning",
        "8. MLOps et orchestration",
        "9. Restitution et supervision",
        "10. Gouvernance et RGPD",
        "11. Tests, limites et perspectives",
        "12. Conclusion",
        "Annexes",
    ]
    for item in items:
        para(doc, item, align="left")
    para(
        doc,
        "Les chiffres de ce rapport sont des mesures du projet, détaillées dans docs/mesures.md "
        "et docs/resultats_ml.md. Aucune performance n’est extrapolée.",
        italic=True,
    )
    doc.add_page_break()


def chapter_1(doc):
    h1(doc, "1. Introduction")
    h2(doc, "1.1 Problématique")
    para(
        doc,
        "Les avis clients orientent l’achat. Des faux avis — bots, textes générés, campagnes coordonnées — "
        "faussent les notes produits et abîment la confiance. Une plateforme e-commerce a besoin de repérer "
        "rapidement les avis douteux, sans transformer un score automatique en sanction.",
    )
    para(
        doc,
        "TrustReview AI est une plateforme Big Data locale. Elle ingère un historique d’avis, traite les "
        "nouveaux avis d’une boutique simulée, calcule un score, et présente les signalements à un humain. "
        "Une prédiction n’est jamais une preuve de fraude. Aucun avis n’est supprimé automatiquement.",
    )
    h2(doc, "1.2 Objectifs")
    table(
        doc,
        [
            ["Id", "Objectif", "Critère"],
            ["O1", "Ingérer l’historique", "Amazon chargé en Bronze, Silver et Gold, comptages réconciliés"],
            ["O2", "Classer les avis", "Modèle MLlib évalué sur un test jamais vu, enregistré dans MLflow"],
            ["O3", "Traiter le flux", "Un avis PostgreSQL apparaît dans la chaîne temps réel"],
            ["O4", "Restituer", "Dashboard métier Superset et supervision Grafana"],
            ["O5", "Gouverner", "Catalogue, pseudonymisation, procédure d’effacement testée"],
        ],
    )
    h2(doc, "1.3 Définition d’un avis suspect")
    para(
        doc,
        "Un avis est suspect si au moins une condition est vraie : le score du classifieur est supérieur "
        "ou égal au seuil 0,48, ou une règle comportementale R1, R2 ou R3 se déclenche. Le statut de "
        "modération — non examiné, en attente, fraude confirmée, avis rétabli — reste distinct du statut prédit.",
    )
    para(
        doc,
        "Dans tout le rapport et dans les tableaux de bord, le libellé utilisé est « avis au style suspect ». "
        "Le modèle apprend à reconnaître un texte généré par ordinateur. Appliqué à Amazon, qui n’a pas "
        "d’étiquette, il ne prouve pas qu’un avis est faux.",
    )
    h2(doc, "1.4 Publics et périmètre")
    para(
        doc,
        "Deux publics sont visés : les modérateurs, qui examinent une file d’avis signalés, et les "
        "responsables e-commerce, qui suivent les indicateurs par produit, catégorie et période. "
        "Le projet inclut l’ingestion batch et temps réel, le Lakehouse, la qualité, le cube, le ML, "
        "les tableaux de bord et la gouvernance. Il exclut une interface web de modération : les décisions "
        "humaines sont simulées par SQL sur PostgreSQL.",
    )


def chapter_2(doc):
    h1(doc, "2. Données")
    h2(doc, "2.1 Sources")
    para(
        doc,
        "Quatre sources alimentent la plateforme. Seules les deux premières contiennent des données réelles. "
        "PostgreSQL et Kafka transportent un flux simulé construit à partir de ces jeux.",
    )
    table(
        doc,
        [
            ["Source", "Nature", "Volume mesuré", "Rôle"],
            ["Amazon Reviews 2023", "Réelle, non étiquetée", "1 001 301 avis gardés", "Historique et scoring"],
            ["Fake Reviews Dataset", "Étiquetée CG / OR", "40 432 avis, 10 catégories", "Entraînement"],
            ["PostgreSQL shop", "Simulée", "Catalogue + flux boutique", "CDC temps réel"],
            ["Kafka", "Transport CDC", "3 topics, rétention 7 jours", "Couche vitesse"],
        ],
    )
    h2(doc, "2.2 Volumes Amazon")
    para(
        doc,
        "Le corpus Amazon 2023 complet dépasse ce qui tient sur le poste. Un échantillonnage déterministe "
        "en flux garde une ligne si crc32(ligne) est sous un seuil calibré. Le tirage est rejouable. "
        "Les avis datés du 1er janvier 2023 ou après sont réservés au générateur et exclus de l’historique.",
    )
    table(
        doc,
        [
            ["Catégorie", "Lignes lues", "Gardées", "Historique", "Réserve"],
            ["Pet_Supplies", "16 827 862", "334 794", "315 456", "19 338"],
            ["Toys_and_Games", "16 260 406", "332 404", "314 118", "18 286"],
            ["Sports_and_Outdoors", "19 595 170", "334 103", "320 011", "14 092"],
            ["Total", "52 683 438", "1 001 301", "949 585", "51 716"],
        ],
    )
    para(
        doc,
        "Les métadonnées des produits cités représentent 385 107 lignes. Le chargement Bronze a retrouvé, "
        "pour chacun des sept fichiers, le même nombre de lignes que le fichier source. Un second "
        "chargement ignore les fichiers déjà enregistrés dans ops.ingested_files.",
    )
    h2(doc, "2.3 Réel contre simulé")
    para(
        doc,
        "Amazon 2023 et le Fake Reviews Dataset sont des jeux de recherche. La boutique PostgreSQL est "
        "fictive : un générateur y insère des avis Amazon réservés et une part d’avis CG. Chaque ligne "
        "porte une source replay_amazon, injected_cg ou synthetic_burst, conservée jusqu’en Gold. "
        "Le catalogue boutique chargé pour la démo couvre Pet_Supplies, soit 11 814 produits.",
    )
    h2(doc, "2.4 Limite des étiquettes")
    para(
        doc,
        "L’étiquette d’apprentissage vient uniquement du Fake Reviews Dataset : CG pour un texte généré, "
        "OR pour un texte original. Ce jeu oppose surtout des textes de type GPT-2 à des avis humains. "
        "Il ne décrit pas les avis rémunérés écrits par des humains. Amazon 2023 n’a aucune étiquette "
        "de fraude : on ne peut y mesurer ni précision ni rappel. Les signaux comportementaux sont donc "
        "calculés par règles explicites, pas appris.",
    )


def chapter_3(doc):
    h1(doc, "3. Architecture")
    h2(doc, "3.1 Pourquoi Lambda plutôt que Kappa")
    para(
        doc,
        "L’architecture retenue est Lambda, simplifiée par Delta Lake : les couches batch et vitesse "
        "écrivent dans les mêmes tables et partagent le même code de transformation. Kappa serait adapté "
        "si toute la donnée arrivait par Kafka avec une longue rétention. Ici, l’historique est un ensemble "
        "de fichiers statiques, et le modèle se réentraîne périodiquement.",
    )
    table(
        doc,
        [
            ["Critère", "Lambda, retenue", "Kappa"],
            ["Historique fichiers", "Lu directement en batch par Spark", "Réinjection dans Kafka, coûteuse en local"],
            ["Réentraînement", "Batch naturel, jeu figé et versionné", "Possible, mais artificiel"],
            ["Rescoring complet", "Job batch sur Silver", "Rejeu complet du journal Kafka"],
            ["Temps réel", "Structured Streaming", "Identique"],
            ["Deux bases de code", "Évité par src/common", "Un seul chemin"],
        ],
    )
    h2(doc, "3.2 Limites de Lambda")
    bullets(
        doc,
        [
            "Deux chemins doivent être exploités : le batch Airflow / make, et le job Spark Streaming permanent.",
            "Batch et streaming peuvent écrire en même temps dans les mêmes tables Delta, avec un risque de MERGE concurrent.",
            "Les agrégats et le cube ne sont recalculés que par le batch. Entre deux passages, le cube est en retard sur le fait.",
            "Un rescoring complet après un nouveau modèle coûte un passage batch sur tout Silver.",
        ],
    )
    h2(doc, "3.3 Schéma d’ensemble")
    add_image(doc, FIG / "architecture.png", 6.5)
    caption(doc, "Figure 1 — Architecture Lambda : sources, vitesse, Lakehouse, restitution.")
    para(
        doc,
        "La couche batch suit les fichiers Amazon et Fake Reviews jusqu’à Gold, puis le réentraînement. "
        "La couche vitesse capture les changements PostgreSQL, les transporte dans Kafka, et les fait "
        "descendre jusqu’à Gold. Airflow orchestre le batch. Le streaming est un job permanent lancé "
        "par Docker Compose. Gold est lu par Spark Thrift puis Superset. Les métriques de micro-lots "
        "vont dans PostgreSQL ops, puis Grafana.",
    )
    h2(doc, "3.4 Médaillon et réconciliation")
    add_image(doc, FIG / "medaillon.png", 6.4)
    caption(doc, "Figure 2 — Médaillon Bronze, Silver, Gold.")
    para(
        doc,
        "Bronze conserve la donnée telle que reçue, y compris les lignes illisibles. Silver type, "
        "dédoublonne, pseudonymise et contrôle. Gold construit l’étoile, les features, les règles, "
        "les prédictions et le cube. La réconciliation se fait par MERGE sur review_id : un même avis "
        "n’existe qu’une fois, qu’il vienne du batch ou du flux.",
    )


def chapter_4(doc):
    h1(doc, "4. Ingestion et Lakehouse")
    h2(doc, "4.1 Ingestion fichiers")
    para(
        doc,
        "bronze_files.py copie chaque fichier dans la table Bronze voulue, conserve le contenu d’origine "
        "dans _raw, et ajoute _ingested_at, _source, _source_file, _run_id et _ingest_date. Les lignes "
        "illisibles restent en Bronze avec _parse_error. Le registre ops.ingested_files, fondé sur le "
        "chemin et le SHA-256, empêche un double chargement.",
    )
    h2(doc, "4.2 Flux CDC")
    add_image(doc, FIG / "cdc.png", 6.4)
    caption(doc, "Figure 3 — Chaîne temps réel PostgreSQL → Debezium → Kafka → Spark → Gold.")
    para(
        doc,
        "Debezium lit le WAL logique de PostgreSQL. Kafka conserve trois topics : reviews, products et "
        "moderation_decisions, avec trois partitions pour les avis et une rétention de sept jours. "
        "Spark Structured Streaming exécute six requêtes : trois lectures Kafka vers Bronze, trois "
        "traitements aval vers Silver, scoring et Gold. Les écritures Bronze sont idempotentes.",
    )
    para(
        doc,
        "Mesures : sur trois insertions manuelles, l’avis devient visible en Bronze en 5,5 à 9,9 secondes. "
        "Un redémarrage du streaming en plein flux a produit 1 203 lignes Bronze, égales aux 1 203 offsets "
        "Kafka et aux 1 203 lignes PostgreSQL, sans doublon. Le test make e2e a fait arriver un nouvel avis "
        "en Gold avec model_version = 1 ; le délai mesuré entre l’insertion et Gold est de 192,2 secondes.",
    )
    h2(doc, "4.3 Silver et Gold")
    para(
        doc,
        "Silver fusionne l’historique et le CDC par MERGE sur review_id. L’identifiant est déterministe : "
        "SHA-256 de la source et de l’identifiant natif. L’utilisateur est pseudonymisé dès cette couche. "
        "Les rejets vont dans silver.quarantine avec leur motif. Gold expose fact_review, cinq dimensions, "
        "les features, les prédictions horodatées et les agrégats. Hive Metastore catalogue les tables Delta.",
    )
    add_image(doc, FIG / "lignage.png", 6.4)
    caption(doc, "Figure 4 — Lignage des sources jusqu’au dashboard Superset.")


def chapter_5(doc):
    h1(doc, "5. Qualité des données")
    para(
        doc,
        "Les contrôles Great Expectations s’appliquent à l’entrée de Silver. Chaque table a une suite "
        "critique, bloquante, et une suite d’avertissement. Les Data Docs HTML documentent le résultat. "
        "Un avis mal formé n’est pas perdu : il reste traçable en quarantaine.",
    )
    table(
        doc,
        [
            ["Contrôle", "Résultat mesuré"],
            ["silver.reviews", "939 920 lignes ; GX 8/8 critiques et 4/4 avertissements"],
            ["silver.labelled_reviews", "40 420 lignes ; GX 4/4 et 3/3"],
            ["silver.products", "385 107 produits"],
            ["silver.quarantine", "1 278 lignes au premier passage, 1 267 après correction des doublons"],
            ["Avis mal formé", "Note 9 et texte vide → quarantaine, motif empty_text"],
            ["Identifiant en clair", "0 user_id dans Silver et Gold ; pseudonyme de 64 caractères"],
        ],
    )
    para(
        doc,
        "Silver refuse une note hors de 1 à 5, une date future, un produit absent et un texte vide. "
        "Le titre manquant devient une chaîne vide. Un incident de doublons en quarantaine a été corrigé : "
        "une ligne brute répétée produisait le même quarantine_id, et le MERGE insérait chaque copie. "
        "La source est désormais dédoublonnée avant le MERGE.",
    )


def chapter_6(doc):
    h1(doc, "6. Analytics")
    h2(doc, "6.1 Schéma en étoile")
    add_image(doc, FIG / "etoile.png", 6.2)
    caption(doc, "Figure 5 — Schéma en étoile Gold.")
    para(
        doc,
        "Le fait est au grain de l’avis. dim_status croise le statut prédit, légitime ou suspect, et le "
        "statut de modération. Après construction, fact_review et silver.reviews ont le même nombre de "
        "lignes, sans doublon ni clé orpheline. Le cube compte 5 226 cellules, et son total égale celui du fait.",
    )
    h2(doc, "6.2 Règles comportementales")
    table(
        doc,
        [
            ["Règle", "Définition", "Avis signalés"],
            ["R1", "Rafale d’avis sur un produit en 10 minutes", "368"],
            ["R2", "Utilisateur prolifique le même jour", "16 362"],
            ["R3", "Note 1 ou 5 loin de la moyenne produit, dans une rafale", "33"],
        ],
    )
    para(
        doc,
        "Les seuils sont le percentile 99 de l’historique. Sur l’échantillon, qui garde environ un avis "
        "sur cinquante, ce percentile tombe à 1. Les règles se déclenchent donc dès le deuxième avis, "
        "et R2 domine. Ces seuils ne sont pas transposables tels quels à un flux non échantillonné.",
    )
    h2(doc, "6.3 Enseignements du cube")
    para(
        doc,
        "Après scoring du champion, le cube compte 108 485 avis suspects, soit 11,54 %. Parmi eux, "
        "93 694 viennent du modèle et 16 362 de R2 ; un avis peut cumuler plusieurs motifs. Les suspects "
        "se répartissent en 36,49 % pour Toys_and_Games, 33,91 % pour Pet_Supplies et 29,60 % pour "
        "Sports_and_Outdoors. Les sept requêtes analytiques s’exécutent en 1,1 à 9,6 secondes.",
    )
    para(
        doc,
        "Ces taux sont des taux de signalement. Ils ne mesurent pas une fraude réelle sur Amazon.",
    )


def chapter_7(doc):
    h1(doc, "7. Machine Learning")
    h2(doc, "7.1 Protocole")
    add_image(doc, FIG / "ml_pipeline.png", 6.5)
    caption(doc, "Figure 6 — Chaîne d’entraînement, de choix et de scoring.")
    para(
        doc,
        "Le modèle prédit si un avis ressemble au style des textes générés. La table d’entrée est "
        "silver.labelled_reviews. Après dédoublonnage par empreinte du texte, il reste 40 391 avis, "
        "sans empreinte à étiquettes contradictoires. Le découpage est 70 / 15 / 15, stratifié par "
        "label et catégorie, graine 42 : 28 268 avis d’entraînement, 6 057 de validation, 6 066 de test. "
        "Aucune empreinte n’est commune au train et au test. Tout le prétraitement est dans le Pipeline "
        "MLlib, ajusté sur l’entraînement seul. Le test n’est utilisé qu’une fois.",
    )
    h2(doc, "7.2 Comparaison des modèles")
    add_image(doc, FIG / "08_ml_f1.png", 5.8)
    caption(doc, "Figure 7 — F1 de validation des trois modèles et de la référence longueur.")
    table(
        doc,
        [
            ["Modèle", "Précision", "Rappel", "F1", "AUC-ROC", "AUC-PR"],
            ["Régression logistique", "0,9322", "0,9134", "0,9227", "0,9756", "0,9796"],
            ["Naive Bayes", "0,8876", "0,8843", "0,8859", "0,9537", "0,9598"],
            ["Forêt aléatoire", "0,8023", "0,8893", "0,8436", "0,9275", "0,9324"],
            ["Longueur seule", "0,5121", "0,9931", "0,6757", "0,5635", "0,5287"],
        ],
    )
    para(
        doc,
        "Le critère principal est le F1 de validation de la classe suspecte. La régression logistique "
        "gagne, avec un écart de 0,037 sur Naive Bayes. Elle est aussi plus adaptée au flux : prédiction "
        "rapide, coefficients lisibles pour expliquer un signalement. La référence « longueur seule » "
        "montre que le problème ne se réduit pas à la taille du texte.",
    )
    h2(doc, "7.3 Ablation, transfert et déséquilibre")
    table(
        doc,
        [
            ["Variante", "F1 validation", "AUC-ROC"],
            ["Texte seul", "0,9163", "0,9727"],
            ["Style + catégorie seuls", "0,7662", "0,8362"],
            ["Combiné", "0,9227", "0,9756"],
        ],
    )
    para(
        doc,
        "Le texte porte l’essentiel du signal. La combinaison gagne 0,006 de F1 par rapport au texte seul. "
        "En leave-one-category-out, le F1 va de 0,836 sur Movies_and_TV à 0,926 sur Sports_and_Outdoors : "
        "le modèle dépend de la catégorie. Sur une variante à 10 % de suspects, la pondération des classes "
        "dégrade le F1, de 0,758 à 0,725. Le champion est donc entraîné sur le jeu équilibré, sans poids de classe.",
    )
    h2(doc, "7.4 Choix du modèle et résultats de test")
    para(
        doc,
        "Le modèle retenu est une régression logistique, regParam 0,1, elasticNet 0, seuil 0,48. "
        "Ce seuil maximise le F1 de validation. Sur le test, utilisé une seule fois : précision 0,9336, "
        "rappel 0,9132, F1 0,9233, AUC-ROC 0,9783, AUC-PR 0,9808.",
    )
    add_image(doc, FIG / "09_confusion.png", 4.4)
    caption(doc, "Figure 8 — Matrice de confusion du champion v1 sur 6 066 avis de test.")
    para(
        doc,
        "Lecture : 197 avis originaux seraient envoyés à tort en file de modération ; 263 avis générés "
        "passeraient inaperçus. Environ 93 % des avis signalés sur ce test étaient bien des textes générés. "
        "Le rechargement depuis le registry retrouve la même matrice ; l’écart maximal sur les métriques "
        "est 8,9×10⁻⁶.",
    )
    h2(doc, "7.5 Application aux avis Amazon")
    para(
        doc,
        "Le champion v1 a scoré 939 923 avis Amazon. 93 694 dépassent le seuil, soit 10,0 %. "
        "La probabilité moyenne est 0,2616. Ces avis sont des avis au style suspect. Leur proportion "
        "réelle de faux avis n’est pas mesurable sans étiquettes. Seule une décision de modérateur fait foi.",
    )


def chapter_8(doc):
    h1(doc, "8. MLOps et orchestration")
    para(
        doc,
        "MLflow suit l’expérience trustreview-classification. Chaque combinaison d’hyperparamètres a un run. "
        "Le modèle retenu est enregistré sous trustreview-classifier, version 1, d’abord alias challenger "
        "puis champion. La promotion exige un F1 de validation supérieur au plancher de la référence longueur.",
    )
    add_image(doc, FIG / "shot_mlflow.png", 6.2)
    caption(doc, "Figure 9 — MLflow : trustreview-classifier version 1, alias champion.")
    para(
        doc,
        "Le même champion score le batch et le streaming. Au démarrage, le job de flux charge "
        "models:/trustreview-classifier@champion. Un contrôle de rechargement a retrouvé les mêmes "
        "prédictions sur le jeu de test. Un correctif a été nécessaire : le modèle doit être téléchargé "
        "dans le volume partagé du Lakehouse, sinon les exécuteurs ne voient pas le fichier.",
    )
    para(
        doc,
        "Deux DAG Airflow existent : trustreview_pipeline pour Bronze, Silver, Great Expectations, Gold "
        "et le scoring, et trustreview_erasure pour le droit à l’effacement. Les DAG sont importés, "
        "mais encore en pause : une exécution complète des tâches n’a pas été validée. Airflow 2.10.5 "
        "est une version hors support, choisie pour sa stabilité avec Spark. Cette limite doit être citée.",
    )
    add_image(doc, FIG / "shot_spark.png", 6.5)
    caption(doc, "Figure 10 — Spark Master : streaming et Thrift en cours d’exécution.")


def chapter_9(doc, shots):
    h1(doc, "9. Restitution et supervision")
    para(
        doc,
        "Deux interfaces web sont prévues. Superset répond aux questions métier sur Gold. Grafana "
        "surveille la santé technique de la chaîne. Il n’y a pas d’application web de modération.",
    )
    h2(doc, "9.1 Superset")
    para(
        doc,
        "Le dashboard « TrustReview – modération » lit Gold via Spark Thrift. Il présente les avis "
        "analysés, la part d’avis au style suspect, la répartition par catégorie, l’évolution mensuelle, "
        "le top des produits à risque, le croisement note × statut, le flux boutique et la répartition "
        "légitime / suspect par note. Les graphiques portent la mention « signalé par le modèle, non confirmé ».",
    )
    add_image(doc, shots["superset_kpi"], 6.2)
    caption(doc, "Figure 11 — Superset sur l’échantillon de démo : 5,97 k avis, 16,9 % signalés.")
    add_image(doc, shots["superset_cat"], 6.2)
    caption(doc, "Figure 12 — Part et volume d’avis au style suspect par catégorie, échantillon.")
    add_image(doc, shots["superset_flow"], 6.2)
    caption(doc, "Figure 13 — Flux boutique scoré et répartition par note.")
    para(
        doc,
        "Ces captures viennent de l’instance locale sur l’échantillon. Le taux de 16,9 % n’est pas "
        "comparable au taux de 10 % mesuré sur les données complètes. Sur l’échantillon, le top produits "
        "avec au moins 30 avis est vide : le volume par produit est trop faible.",
    )
    h2(doc, "9.2 Grafana")
    para(
        doc,
        "Grafana lit ops.stream_metrics via le compte grafana_ro, et Prometheus pour l’état des services. "
        "Le dashboard « TrustReview – Pipeline temps réel » montre le débit, la durée des micro-lots, "
        "la latence p50/p95, le retard Kafka, les erreurs, les prédictions et l’âge du dernier micro-lot. "
        "Le réglage par défaut « Last 1 hour » affiche No data s’il n’y a pas eu d’avis dans l’heure. "
        "Les dernières métriques reviews datent du 20 décembre 2026 à 00:21 UTC ; la plage Last 24 hours "
        "fait réapparaître les courbes.",
    )
    add_image(doc, shots["grafana"], 6.2)
    caption(doc, "Figure 14 — Grafana, pipeline temps réel, plage des dernières 24 heures.")


def chapter_10(doc):
    h1(doc, "10. Gouvernance et RGPD")
    h2(doc, "10.1 Catalogue et traçabilité")
    para(
        doc,
        "Le catalogue s’appuie sur Hive Metastore. Le dictionnaire lisible est governance/catalogue.md, "
        "généré par governance/catalog.py. OpenMetadata n’a pas été déployé : il demanderait plusieurs "
        "gio de RAM alors que Docker est déjà dimensionné au plus juste. La traçabilité repose sur "
        "l’historique Delta, les run_id d’ingestion et les tables ops.",
    )
    h2(doc, "10.2 Rôles")
    add_image(doc, FIG / "acces.png", 5.4)
    caption(doc, "Figure 15 — Séparation des accès : boutique, ops, Lakehouse, Gold.")
    para(
        doc,
        "Debezium a SELECT et REPLICATION sur les tables publiées. Le modérateur lit la file et insère "
        "une décision. grafana_ro lit seulement ops. Superset n’a aucune connexion vers Bronze, Silver "
        "ou shop : ses datasets pointent vers Gold. make check-roles vérifie que grafana_ro lit "
        "ops.stream_metrics et ne peut pas se connecter à shop.",
    )
    h2(doc, "10.3 Pseudonymisation et minimisation")
    para(
        doc,
        "En Silver, user_pseudo_id = HMAC-SHA256(user_id, clé). La clé vit dans .env, exclu de Git. "
        "Elle n’est écrite ni dans une table ni dans MLflow. Un hachage sans clé serait réversible par "
        "dictionnaire. Les e-mails, téléphones et URL présents dans les textes sont masqués. Gold ne "
        "contient ni user_id en clair ni images. Les noms propres ne sont pas détectés de façon fiable.",
    )
    h2(doc, "10.4 Conservation et effacement")
    table(
        doc,
        [
            ["Donnée", "Durée proposée", "Justification"],
            ["Topics Kafka", "7 jours", "Rejeu en cas d’incident"],
            ["Bronze", "6 mois", "Retraitements ; contient l’identifiant en clair"],
            ["Silver et Gold", "24 mois", "Analyse de tendances, déjà pseudonymisés"],
            ["Décisions de modération", "36 mois", "Preuve en cas de contestation"],
        ],
    )
    para(
        doc,
        "Le droit à l’effacement a été testé sur un utilisateur réel ayant 27 avis historiques et "
        "2 avis de flux. Après make erase, les 29 lignes ont disparu des tables concernées. Le voyage "
        "dans le temps vers la version antérieure est illisible après VACUUM. Un nouvel avis du même "
        "compte part en quarantaine avec le motif erased_user. Une troisième exécution ne supprime plus "
        "rien : l’opération est idempotente. Des restes physiques peuvent subsister temporairement dans "
        "un segment Kafka actif ou dans le WAL retenu par le slot Debezium ; ils sont documentés comme limite.",
    )
    h2(doc, "10.5 AIPD simplifiée")
    bullets(
        doc,
        [
            "Finalité : détecter des avis au style suspect et aider la modération, rien d’autre.",
            "Base légale envisagée : intérêt légitime de la plateforme à lutter contre la fraude.",
            "Pas de décision entièrement automatisée : aucun avis n’est retiré sans un humain.",
            "Données : identifiant utilisateur Amazon, texte d’avis, note, produit, horodatage.",
            "Risque principal : faux signalement. Mesure : examen humain, libellé non accusatoire.",
            "Mesures : pseudonymisation, minimisation, accès par rôle, procédure d’effacement testée.",
        ],
    )


def chapter_11(doc):
    h1(doc, "11. Tests, limites et perspectives")
    h2(doc, "11.1 Tests")
    table(
        doc,
        [
            ["Test", "Résultat"],
            ["Tests unitaires et fumée Delta / Metastore", "Réussis"],
            ["Great Expectations Silver", "Suites critiques et avertissements réussies"],
            ["Contrôles Gold", "Silver = Gold, 0 doublon, cube = fait"],
            ["make e2e", "Avis CDC présent en Gold, modèle v1, métriques avancées"],
            ["make check-roles", "grafana_ro lit ops et n’accède pas à shop"],
            ["Preuve d’effacement", "0 ligne restante dans les tables métier"],
        ],
    )
    h2(doc, "11.2 Limites")
    bullets(
        doc,
        [
            "Le modèle détecte un style de texte généré, pas un avis rémunéré écrit par un humain.",
            "Le taux d’avis au style suspect sur Amazon n’est pas un taux de fraude.",
            "L’échantillon d’environ un avis sur cinquante fait tomber les seuils R1/R2 à 1.",
            "Le F1 leave-one-category-out descend à 0,836 hors Movies_and_TV.",
            "La latence insertion → Gold mesurée est de 192 s, au-dessus de la cible de 30 s.",
            "Le catalogue boutique de démo est limité à Pet_Supplies.",
            "Airflow 2.10.5 est hors support ; les DAG sont importés et encore en pause.",
            "Il n’y a pas d’interface web de modération.",
            "Le runbook complet n’a pas été rejoué d’un bloc sur une machine vierge.",
            "Grafana, réglé sur la dernière heure, reste vide tant qu’aucun nouvel avis n’arrive.",
        ],
    )
    h2(doc, "11.3 Perspectives")
    bullets(
        doc,
        [
            "Réentraîner sur des textes produits par des générateurs plus récents.",
            "Recalculer les seuils R1/R2 sur un flux non échantillonné.",
            "Exécuter les DAG Airflow de bout en bout et lever la pause.",
            "Réduire la latence jusqu’à Gold pour se rapprocher de la cible de 30 secondes.",
            "Étendre le catalogue boutique aux trois catégories.",
        ],
    )


def chapter_12(doc):
    h1(doc, "12. Conclusion")
    para(
        doc,
        "TrustReview AI réalise la chaîne demandée : ingestion de fichiers et CDC, Lakehouse médaillon, "
        "contrôles de qualité, cube Spark SQL, classification MLlib, suivi MLflow, dashboard Superset, "
        "supervision Grafana et mesures RGPD. L’architecture Lambda est justifiée par le volume historique "
        "et le besoin de traiter un nouvel avis sans attendre le batch. Sa limite principale est la "
        "coexistence de deux chemins et le retard des agrégats entre deux passages batch.",
    )
    para(
        doc,
        "Le champion v1 atteint un F1 de 0,9233 sur le test étiqueté. Sur Amazon, le système signale "
        "des avis au style suspect et laisse la décision à un modérateur. C’est le point central du projet : "
        "un score ouvre un examen, il ne ferme pas le dossier.",
    )


def annexes(doc):
    h1(doc, "Annexes")
    h2(doc, "A. Interfaces locales")
    table(
        doc,
        [
            ["Service", "URL"],
            ["Superset", "http://localhost:8088"],
            ["Grafana", "http://localhost:3001"],
            ["MLflow", "http://localhost:5001"],
            ["Spark Master", "http://localhost:8080"],
            ["Airflow", "http://localhost:8082"],
        ],
    )
    para(doc, "Les identifiants sont dans le fichier .env local, exclu de Git.")
    h2(doc, "B. Répartition documentée")
    para(
        doc,
        "L’énoncé demande un trinôme. Dans le dépôt, la répartition actuelle est la suivante. "
        "Ouiam : phases 1 à 7, infrastructure, ingestion, Lakehouse, qualité, streaming, ML, effacement. "
        "Wiam : Superset, Grafana, DAG Airflow, rôles, catalogue, test e2e et docs/resultats_ml.md. "
        "Les fiches de contribution individuelles restent à signer.",
    )
    h2(doc, "C. Sources des chiffres")
    para(
        doc,
        "docs/mesures.md (volumes, latences, GX, ML, effacement, e2e) ; "
        "docs/resultats_ml.md (protocole, comparaison, matrice, scoring Amazon) ; "
        "docs/avancement.md (validation phase par phase) ; "
        "docs/cahier_des_charges.md (objectifs, architecture, plan du rapport).",
    )


def main() -> None:
    shots = prepare_shots()
    doc = Document()
    setup(doc)
    cover(doc)
    toc(doc)
    chapter_1(doc)
    chapter_2(doc)
    chapter_3(doc)
    chapter_4(doc)
    chapter_5(doc)
    chapter_6(doc)
    chapter_7(doc)
    chapter_8(doc)
    chapter_9(doc, shots)
    chapter_10(doc)
    chapter_11(doc)
    chapter_12(doc)
    annexes(doc)
    doc.save(OUT)
    print(f"wrote {OUT}")


if __name__ == "__main__":
    main()

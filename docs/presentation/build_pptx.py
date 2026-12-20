#!/usr/bin/env python3
"""Génère la présentation de soutenance TrustReview AI."""
from __future__ import annotations

from pathlib import Path

from PIL import Image
from pptx import Presentation
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_SHAPE
from pptx.enum.text import MSO_ANCHOR, PP_ALIGN
from pptx.oxml import parse_xml
from pptx.util import Emu, Inches, Pt

ROOT = Path(__file__).resolve().parent
FRAMES = ROOT / "crops"
OUT = ROOT / "TrustReview-AI.pptx"

W, H = Inches(13.333), Inches(7.5)

NAVY = RGBColor(0x0C, 0x16, 0x26)
NAVY2 = RGBColor(0x14, 0x24, 0x3A)
TEAL = RGBColor(0x2B, 0xB3, 0xA0)
TEAL_DK = RGBColor(0x1A, 0x7A, 0x6E)
WHITE = RGBColor(0xFF, 0xFF, 0xFF)
OFF = RGBColor(0xF4, 0xF7, 0xF8)
INK = RGBColor(0x1B, 0x24, 0x32)
MUTED = RGBColor(0x5B, 0x67, 0x75)
LINE = RGBColor(0xD5, 0xDE, 0xE3)
CARD = RGBColor(0xFF, 0xFF, 0xFF)
SOFT = RGBColor(0xE7, 0xF6, 0xF3)


def set_run(run, text, size, color, bold=False, font="Calibri"):
    run.text = text
    run.font.size = Pt(size)
    run.font.color.rgb = color
    run.font.bold = bold
    run.font.name = font


def add_text(slide, l, t, w, h, text, size=18, color=INK, bold=False, align=PP_ALIGN.LEFT, anchor=MSO_ANCHOR.TOP):
    box = slide.shapes.add_textbox(Inches(l), Inches(t), Inches(w), Inches(h))
    tf = box.text_frame
    tf.word_wrap = True
    tf.auto_size = None
    tf.margin_left = Emu(0)
    tf.margin_right = Emu(0)
    tf.margin_top = Emu(0)
    tf.margin_bottom = Emu(0)
    try:
        tf._txBody.bodyPr.set("anchor", {MSO_ANCHOR.TOP: "t", MSO_ANCHOR.MIDDLE: "ctr", MSO_ANCHOR.BOTTOM: "b"}[anchor])
    except Exception:
        pass
    p = tf.paragraphs[0]
    p.alignment = align
    set_run(p.add_run(), text, size, color, bold)
    return box


def rect(slide, l, t, w, h, fill, line=None):
    sh = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(l), Inches(t), Inches(w), Inches(h))
    sh.fill.solid()
    sh.fill.fore_color.rgb = fill
    if line is None:
        sh.line.fill.background()
    else:
        sh.line.color.rgb = line
        sh.line.width = Pt(1)
    sh.shadow.inherit = False
    return sh


def rrect(slide, l, t, w, h, fill, line=None):
    sh = slide.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, Inches(l), Inches(t), Inches(w), Inches(h))
    sh.fill.solid()
    sh.fill.fore_color.rgb = fill
    if line is None:
        sh.line.fill.background()
    else:
        sh.line.color.rgb = line
        sh.line.width = Pt(1)
    sh.shadow.inherit = False
    # tighten corner
    try:
        sh.adjustments[0] = 0.08
    except Exception:
        pass
    return sh


def footer(slide, n, total, dark=False):
    color = RGBColor(0x9A, 0xA8, 0xB5) if dark else MUTED
    add_text(slide, 0.5, 7.18, 8, 0.24, "TrustReview AI  ·  Projet Big Data", 11, color)
    add_text(slide, 11.2, 7.18, 1.6, 0.24, f"{n}  /  {total}", 11, color, align=PP_ALIGN.RIGHT)


def header_bar(slide, kicker, title):
    rect(slide, 0, 0, 13.333, 7.5, OFF)
    rect(slide, 0, 0, 13.333, 0.12, TEAL)
    add_text(slide, 0.5, 0.28, 12.3, 0.28, kicker.upper(), 12, TEAL_DK, True)
    add_text(slide, 0.5, 0.54, 12.3, 0.5, title, 28, NAVY, True)


def bullets(slide, l, t, w, h, items, size=16, color=INK, spacing=10):
    box = slide.shapes.add_textbox(Inches(l), Inches(t), Inches(w), Inches(h))
    tf = box.text_frame
    tf.word_wrap = True
    tf.margin_left = Emu(0)
    tf.margin_right = Emu(0)
    tf.margin_top = Emu(0)
    for i, item in enumerate(items):
        p = tf.paragraphs[0] if i == 0 else tf.add_paragraph()
        p.alignment = PP_ALIGN.LEFT
        p.level = 0
        p.space_after = Pt(spacing)
        set_run(p.add_run(), "▸  " + item, size, color)
    return box


def kpi(slide, l, t, w, h, value, label):
    rrect(slide, l, t, w, h, WHITE, LINE)
    add_text(slide, l + 0.16, t + 0.16, w - 0.32, 0.5, value, 26, TEAL_DK, True)
    add_text(slide, l + 0.16, t + 0.68, w - 0.32, 0.55, label, 13, MUTED)


def add_pic(slide, path, l, t, w):
    im = Image.open(path)
    h = w * im.height / im.width
    slide.shapes.add_picture(str(path), Inches(l), Inches(t), Inches(w), Inches(h))
    return h


def style_table(table, header=True):
    for i, row in enumerate(table.rows):
        for cell in row.cells:
            tc = cell._tc
            tcPr = tc.get_or_add_tcPr()
            fill = "0C1626" if i == 0 and header else ("F4F7F8" if i % 2 == 0 else "FFFFFF")
            # remove existing solid fill
            for child in list(tcPr):
                if "solidFill" in child.tag:
                    tcPr.remove(child)
            tcPr.append(parse_xml(
                f'<a:solidFill xmlns:a="http://schemas.openxmlformats.org/drawingml/2006/main">'
                f'<a:srgbClr val="{fill}"/></a:solidFill>'
            ))
            for p in cell.text_frame.paragraphs:
                p.alignment = PP_ALIGN.LEFT
                for run in p.runs:
                    run.font.name = "Calibri"
                    run.font.size = Pt(12)
                    run.font.bold = i == 0
                    run.font.color.rgb = WHITE if i == 0 else INK
            cell.margin_left = Inches(0.08)
            cell.margin_right = Inches(0.08)
            cell.margin_top = Inches(0.05)
            cell.margin_bottom = Inches(0.05)
            cell.vertical_anchor = MSO_ANCHOR.MIDDLE


def fill_table(table, rows):
    for r, row in enumerate(rows):
        for c, val in enumerate(row):
            cell = table.cell(r, c)
            cell.text = ""
            p = cell.text_frame.paragraphs[0]
            set_run(p.add_run(), val, 12, WHITE if r == 0 else INK, bold=(r == 0 or c == 0))


TOTAL = 15


def slide_title(prs):
    s = prs.slides.add_slide(prs.slide_layouts[6])
    rect(s, 0, 0, 13.333, 7.5, NAVY)
    rect(s, 0, 0, 0.18, 7.5, TEAL)
    add_text(s, 0.7, 1.55, 12, 0.35, "PROJET PROCESSUS DÉCISIONNEL BIG DATA", 14, TEAL, True)
    add_text(s, 0.7, 2.05, 12, 1.1, "TrustReview AI", 54, WHITE, True)
    add_text(
        s, 0.7, 3.25, 11.2, 1.1,
        "Plateforme locale de détection d’avis au style suspect.\nArchitecture Lambda, Delta Lake, Spark MLlib, temps réel.",
        22, RGBColor(0xC5, 0xD0, 0xD8),
    )
    add_text(s, 0.7, 5.55, 8, 0.35, "Soutenance  ·  décembre 2026", 16, RGBColor(0x9A, 0xA8, 0xB5))
    add_text(s, 0.7, 5.95, 10, 0.35, "Ouiam  ·  Wiam", 16, WHITE, True)
    footer(s, 1, TOTAL, dark=True)


def slide_probleme(prs):
    s = prs.slides.add_slide(prs.slide_layouts[6])
    header_bar(s, "Contexte", "Le problème métier")
    bullets(s, 0.5, 1.3, 7.4, 3.4, [
        "Les faux avis (bots, textes générés, campagnes) faussent les notes produits.",
        "Les acheteurs perdent confiance ; les équipes e-commerce voient des signaux trop tard.",
        "Il faut classer chaque avis, expliquer le signal, et laisser un humain décider.",
        "Une prédiction n’est jamais une preuve de fraude, ni un motif de suppression automatique.",
    ], 18, INK, 12)
    rrect(s, 8.2, 1.35, 4.6, 4.9, WHITE, LINE)
    add_text(s, 8.45, 1.55, 4.2, 0.35, "Deux publics", 16, NAVY, True)
    add_text(s, 8.45, 2.05, 4.2, 0.3, "Modérateurs", 15, TEAL_DK, True)
    add_text(s, 8.45, 2.38, 4.2, 1.0, "File d’avis au style suspect, avec score et motif, à confirmer ou rétablir.", 14, MUTED)
    add_text(s, 8.45, 3.5, 4.2, 0.3, "Responsables e-commerce", 15, TEAL_DK, True)
    add_text(s, 8.45, 3.85, 4.2, 1.1, "Indicateurs par produit, catégorie et période. Le taux affiché est un taux de signalement.", 14, MUTED)
    add_text(s, 8.45, 5.15, 4.2, 0.8, "Libellé obligatoire : « avis au style suspect », jamais « faux avis ».", 14, INK, True)
    footer(s, 2, TOTAL)


def slide_objectifs(prs):
    s = prs.slides.add_slide(prs.slide_layouts[6])
    header_bar(s, "Cahier des charges", "Cinq objectifs mesurables")
    items = [
        ("O1", "Ingérer l’historique", "Amazon 2023 chargé en Bronze, Silver et Gold, comptages réconciliés."),
        ("O2", "Classer les avis", "Modèle MLlib évalué sur un test jamais vu, enregistré dans MLflow."),
        ("O3", "Traiter le flux", "Un avis PostgreSQL doit apparaître scoré rapidement en Gold."),
        ("O4", "Restituer", "Dashboard métier Superset et supervision Grafana."),
        ("O5", "Gouverner", "Catalogue, pseudonymisation, procédure d’effacement testée."),
    ]
    for i, (oid, title, desc) in enumerate(items):
        y = 1.28 + i * 1.08
        rrect(s, 0.5, y, 12.3, 0.98, WHITE, LINE)
        rrect(s, 0.7, y + 0.24, 0.9, 0.5, SOFT)
        add_text(s, 0.7, y + 0.32, 0.9, 0.36, oid, 16, TEAL_DK, True, PP_ALIGN.CENTER)
        add_text(s, 1.85, y + 0.16, 10.6, 0.34, title, 18, NAVY, True)
        add_text(s, 1.85, y + 0.52, 10.6, 0.34, desc, 14, MUTED)
    footer(s, 3, TOTAL)


def slide_donnees(prs):
    s = prs.slides.add_slide(prs.slide_layouts[6])
    header_bar(s, "Sources", "Données réelles et boutique simulée")
    kpi(s, 0.5, 1.3, 3.0, 1.4, "1 001 301", "avis Amazon 2023 échantillonnés")
    kpi(s, 3.65, 1.3, 3.0, 1.4, "40 432", "avis étiquetés Fake Reviews")
    kpi(s, 6.8, 1.3, 3.0, 1.4, "3 catégories", "Pet, Toys, Sports")
    kpi(s, 9.95, 1.3, 2.85, 1.4, "CDC", "boutique PostgreSQL")
    rows = [
        ["Source", "Rôle", "Étiquette"],
        ["Amazon Reviews 2023", "Historique et scoring", "Aucune étiquette de fraude"],
        ["Fake Reviews Dataset", "Entraînement du modèle", "CG généré / OR original"],
        ["PostgreSQL shop", "Flux boutique + décisions", "Décision humaine seulement"],
        ["Kafka / Debezium", "Transport des changements", "Enveloppe CDC"],
    ]
    table = s.shapes.add_table(5, 3, Inches(0.5), Inches(2.95), Inches(12.3), Inches(3.5)).table
    table.columns[0].width = Inches(3.4)
    table.columns[1].width = Inches(4.5)
    table.columns[2].width = Inches(4.4)
    fill_table(table, rows)
    style_table(table)
    footer(s, 4, TOTAL)


def slide_archi(prs):
    s = prs.slides.add_slide(prs.slide_layouts[6])
    header_bar(s, "Architecture", "Lambda : batch et vitesse, réconciliés dans Gold")
    # two lanes
    rrect(s, 0.5, 1.3, 12.3, 2.15, WHITE, LINE)
    add_text(s, 0.7, 1.42, 12, 0.3, "Couche batch  ·  historique et réentraînement", 14, TEAL_DK, True)
    steps_b = ["Fichiers\nAmazon / Fake", "Bronze\nDelta", "Silver\n+ GX", "Gold\nétoile + cube", "MLflow\nchampion"]
    for i, lab in enumerate(steps_b):
        x = 0.75 + i * 2.4
        rrect(s, x, 1.85, 2.05, 1.3, SOFT)
        add_text(s, x + 0.08, 2.1, 1.9, 0.9, lab, 14, NAVY, True, PP_ALIGN.CENTER)
    rrect(s, 0.5, 3.65, 12.3, 2.15, WHITE, LINE)
    add_text(s, 0.7, 3.77, 12, 0.3, "Couche vitesse  ·  avis boutique en continu", 14, TEAL_DK, True)
    steps_v = ["PostgreSQL\nshop", "Debezium\nCDC", "Kafka\n3 topics", "Spark\nStreaming", "Gold\nMERGE"]
    for i, lab in enumerate(steps_v):
        x = 0.75 + i * 2.4
        rrect(s, x, 4.2, 2.05, 1.3, RGBColor(0xE8, 0xEE, 0xF5))
        add_text(s, x + 0.08, 4.45, 1.9, 0.9, lab, 14, NAVY, True, PP_ALIGN.CENTER)
    add_text(
        s, 0.5, 6.0, 12.3, 0.9,
        "Pourquoi Lambda : gros historique Amazon + besoin de voir un nouvel avis sans attendre le batch.\n"
        "Réconciliation : batch et streaming écrivent les mêmes tables par MERGE sur review_id. Les agrégats et le cube restent recalculés par le batch.",
        14, MUTED,
    )
    footer(s, 5, TOTAL)


def slide_medaillon(prs):
    s = prs.slides.add_slide(prs.slide_layouts[6])
    header_bar(s, "Lakehouse", "Médaillon Bronze, Silver, Gold")
    cards = [
        ("Bronze", "Ajout seul", [
            "JSON / CDC conservés dans _raw",
            "Fichiers Amazon, Fake Reviews, CDC",
            "Registre ops.ingested_files",
            "Aucune correction métier",
        ]),
        ("Silver", "Propre et contrôlé", [
            "MERGE incrémental",
            "Pseudonymisation HMAC-SHA256",
            "Quarantaine avec motif",
            "Great Expectations bloquant",
        ]),
        ("Gold", "Décisionnel", [
            "Étoile : fact_review + 5 dimensions",
            "Features, règles R1–R3, prédictions",
            "Agrégats et cube Spark SQL",
            "Seul Gold est exposé à Superset",
        ]),
    ]
    for i, (title, sub, items) in enumerate(cards):
        x = 0.5 + i * 4.2
        rrect(s, x, 1.3, 4.0, 4.55, WHITE, LINE)
        rect(s, x, 1.3, 4.0, 0.12, TEAL)
        add_text(s, x + 0.25, 1.6, 3.5, 0.4, title, 24, NAVY, True)
        add_text(s, x + 0.25, 2.1, 3.5, 0.35, sub, 14, TEAL_DK, True)
        bullets(s, x + 0.25, 2.65, 3.5, 2.9, items, 15, INK, 10)
    footer(s, 6, TOTAL)


def slide_stream(prs):
    s = prs.slides.add_slide(prs.slide_layouts[6])
    header_bar(s, "Temps réel", "D’un INSERT boutique jusqu’à Gold")
    bullets(s, 0.5, 1.3, 7.3, 3.6, [
        "Debezium lit le WAL PostgreSQL (réplication logique).",
        "Kafka garde 3 topics, 7 jours : reviews, products, moderation.",
        "Spark Structured Streaming : 3 requêtes Kafka → Bronze, 3 requêtes aval.",
        "Le même champion MLflow score le flux et le batch.",
        "Métriques par micro-lot dans ops.stream_metrics, lues par Grafana.",
    ], 17, INK, 11)
    kpi(s, 8.15, 1.3, 4.65, 1.45, "5,5 – 9,9 s", "visibilité Bronze après INSERT")
    kpi(s, 8.15, 2.9, 4.65, 1.45, "192 s", "INSERT → Gold mesuré par make e2e")
    kpi(s, 8.15, 4.5, 4.65, 1.45, "6 requêtes", "streaming permanent")
    add_text(
        s, 0.5, 5.9, 12.3, 0.95,
        "L’objectif O3 visait moins de 30 s jusqu’en Gold. Bronze tient ce délai. Sur l’échantillon, le trajet complet jusqu’à Gold a pris 192 s : le scoring et les micro-lots aval restent le goulot.",
        14, MUTED,
    )
    footer(s, 7, TOTAL)


def slide_qualite(prs):
    s = prs.slides.add_slide(prs.slide_layouts[6])
    header_bar(s, "Qualité et Gold", "Contrôles, règles, cube décisionnel")
    kpi(s, 0.5, 1.28, 3.0, 1.35, "939 920", "avis en silver.reviews")
    kpi(s, 3.65, 1.28, 3.0, 1.35, "1 278", "lignes en quarantaine")
    kpi(s, 6.8, 1.28, 3.0, 1.35, "8/8", "attentes GX critiques")
    kpi(s, 9.95, 1.28, 2.85, 1.35, "7 requêtes", "cube en 1,1 à 9,6 s")
    rows = [
        ["Règle", "Signal", "Effet"],
        ["R1  Rafale produit", "Trop d’avis sur un produit en 10 min", "flag_burst"],
        ["R2  Utilisateur prolifique", "Trop d’avis le même jour", "flag_user_rate"],
        ["R3  Note déviante", "Note 1 ou 5 loin de la moyenne produit", "flag_rating_dev"],
        ["Modèle ML", "Style proche des textes générés", "p_suspect ≥ 0,48"],
    ]
    table = s.shapes.add_table(5, 3, Inches(0.5), Inches(2.9), Inches(12.3), Inches(3.5)).table
    table.columns[0].width = Inches(3.3)
    table.columns[1].width = Inches(6.0)
    table.columns[2].width = Inches(3.0)
    fill_table(table, rows)
    style_table(table)
    footer(s, 8, TOTAL)


def slide_ml(prs):
    s = prs.slides.add_slide(prs.slide_layouts[6])
    header_bar(s, "Machine Learning", "Trois modèles comparés, un champion")
    bullets(s, 0.5, 1.28, 6.3, 3.3, [
        "Cible : style CG (généré) contre OR (original).",
        "40 391 avis après dédoublonnage, split 70/15/15 stratifié.",
        "Features : TF-IDF, style, catégorie. Pipeline ajusté sur le train seul.",
        "Critère de choix : F1 de validation de la classe suspecte.",
        "Test utilisé une seule fois, après le choix du seuil.",
    ], 16, INK, 9)
    rows = [
        ["Modèle (validation)", "F1", "AUC-ROC"],
        ["Régression logistique", "0,9227", "0,9756"],
        ["Naive Bayes", "0,8859", "0,9537"],
        ["Forêt aléatoire", "0,8436", "0,9275"],
        ["Référence longueur seule", "0,6757", "0,5635"],
    ]
    table = s.shapes.add_table(5, 3, Inches(7.05), Inches(1.28), Inches(5.75), Inches(3.35)).table
    table.columns[0].width = Inches(3.15)
    table.columns[1].width = Inches(1.3)
    table.columns[2].width = Inches(1.3)
    fill_table(table, rows)
    style_table(table)
    rrect(s, 0.5, 5.0, 12.3, 1.85, WHITE, LINE)
    add_text(s, 0.75, 5.18, 11.9, 0.35, "Champion retenu", 16, NAVY, True)
    add_text(
        s, 0.75, 5.58, 11.9, 1.05,
        "Régression logistique, regParam 0,1, seuil 0,48. Test : précision 0,9336 · rappel 0,9132 · F1 0,9233 · AUC-ROC 0,9783.\n"
        "MLflow : trustreview-classifier version 1, alias champion. Le même modèle sert au scoring batch et streaming.",
        15, MUTED,
    )
    footer(s, 9, TOTAL)


def slide_ml_apply(prs):
    s = prs.slides.add_slide(prs.slide_layouts[6])
    header_bar(s, "Application", "Ce que le score dit, et ce qu’il ne dit pas")
    kpi(s, 0.5, 1.28, 4.0, 1.45, "939 923", "avis Amazon scorés par le champion v1")
    kpi(s, 4.7, 1.28, 4.0, 1.45, "10,0 %", "au-dessus du seuil 0,48  ·  93 694 avis")
    kpi(s, 8.9, 1.28, 3.9, 1.45, "11,54 %", "suspects au cube, modèle + règles")
    rrect(s, 0.5, 3.0, 6.2, 3.7, WHITE, LINE)
    add_text(s, 0.75, 3.2, 5.8, 0.35, "Lecture correcte", 16, TEAL_DK, True)
    bullets(s, 0.75, 3.7, 5.7, 2.7, [
        "Le modèle a appris à reconnaître un texte généré.",
        "Amazon n’a pas d’étiquette : on ne mesure ni précision ni rappel.",
        "Un score élevé = avis au style suspect.",
        "Seul un modérateur confirme une fraude.",
    ], 15, INK, 8)
    rrect(s, 6.95, 3.0, 5.85, 3.7, WHITE, LINE)
    add_text(s, 7.2, 3.2, 5.4, 0.35, "Matrice de test (6 066 avis)", 16, TEAL_DK, True)
    rows = [
        ["", "Prédit OR", "Prédit CG"],
        ["Réel OR", "2 838", "197"],
        ["Réel CG", "263", "2 768"],
    ]
    table = s.shapes.add_table(3, 3, Inches(7.2), Inches(3.75), Inches(5.35), Inches(1.7)).table
    fill_table(table, rows)
    style_table(table)
    add_text(s, 7.2, 5.65, 5.35, 0.8, "197 originaux iraient à tort en file. 263 générés passeraient inaperçus.", 13, MUTED)
    footer(s, 10, TOTAL)


def slide_superset(prs):
    s = prs.slides.add_slide(prs.slide_layouts[6])
    header_bar(s, "Restitution métier", "Superset — dashboard de modération")
    add_pic(s, FRAMES / "01-superset-kpis.png", 0.4, 1.22, 7.7)
    h2 = add_pic(s, FRAMES / "04-superset-boutique.png", 8.3, 1.22, 4.6)
    add_text(s, 8.3, 1.32 + h2, 4.6, 2.4,
             "Capture locale sur l’échantillon.\n5,97 k avis  ·  16,9 % signalés, non confirmés.\nLe flux boutique montre le statut prédit et p_suspect.\nhttp://localhost:8088",
             14, MUTED)
    footer(s, 11, TOTAL)


def slide_grafana(prs):
    s = prs.slides.add_slide(prs.slide_layouts[6])
    header_bar(s, "Supervision", "Grafana, MLflow et Spark")
    add_pic(s, FRAMES / "06-grafana.png", 0.4, 1.22, 8.35)
    h2 = add_pic(s, FRAMES / "08-mlflow-champion.png", 8.95, 1.22, 3.95)
    add_text(s, 8.95, 1.35 + h2, 3.95, 3.3,
             "Grafana suit débit, latence, retard Kafka et âge du dernier micro-lot.\n\nMLflow expose le champion v1.\n\nGrafana : localhost:3001\nMLflow : localhost:5001\nSpark : localhost:8080",
             14, MUTED)
    footer(s, 12, TOTAL)


def slide_gouv(prs):
    s = prs.slides.add_slide(prs.slide_layouts[6])
    header_bar(s, "Gouvernance", "Accès, catalogue et RGPD")
    cards = [
        ("Accès", [
            "Rôles debezium, moderator, grafana_ro",
            "Grafana lit seulement la base ops",
            "Superset ne voit que Gold via Thrift",
            "Bronze / Silver restent aux jobs Spark",
        ]),
        ("Catalogue", [
            "Hive Metastore comme catalogue",
            "Dictionnaire governance/catalogue.md",
            "Lignage sources → Gold → dashboard",
            "OpenMetadata écarté : trop de RAM",
        ]),
        ("RGPD", [
            "user_id pseudonymisé HMAC-SHA256",
            "make erase : droit à l’effacement",
            "Liste de blocage ops.erased_users",
            "Nouvel avis d’un compte effacé → quarantaine",
        ]),
    ]
    for i, (title, items) in enumerate(cards):
        x = 0.5 + i * 4.2
        rrect(s, x, 1.3, 4.0, 4.55, WHITE, LINE)
        add_text(s, x + 0.25, 1.55, 3.5, 0.4, title, 22, NAVY, True)
        bullets(s, x + 0.25, 2.2, 3.5, 3.3, items, 15, INK, 12)
    footer(s, 13, TOTAL)


def slide_limites(prs):
    s = prs.slides.add_slide(prs.slide_layouts[6])
    header_bar(s, "Limites", "Ce qu’il faut dire clairement")
    bullets(s, 0.5, 1.3, 12.3, 5.5, [
        "Le modèle détecte un style de texte généré (surtout GPT-2), pas un avis rémunéré écrit par un humain.",
        "Le taux d’avis au style suspect n’est pas un taux de fraude.",
        "L’échantillon Amazon (~1 avis sur 50) fait tomber les seuils p99 de R1/R2 à 1.",
        "Leave-one-category-out : le F1 descend à 0,836 hors Movies_and_TV.",
        "Latence INSERT → Gold mesurée à 192 s sur l’échantillon, au-dessus de la cible de 30 s.",
        "Airflow 2.10.5 est hors support ; les DAGs sont importés, encore en pause.",
        "Pas d’interface web de modération : les décisions passent par SQL sur PostgreSQL.",
        "Le runbook complet n’a pas été rejoué d’un bloc sur une machine vierge.",
    ], 17, INK, 9)
    footer(s, 14, TOTAL)


def slide_fin(prs):
    s = prs.slides.add_slide(prs.slide_layouts[6])
    rect(s, 0, 0, 13.333, 7.5, NAVY)
    rect(s, 0, 0, 0.18, 7.5, TEAL)
    add_text(s, 0.7, 0.55, 12, 0.3, "CONCLUSION", 13, TEAL, True)
    add_text(s, 0.7, 0.95, 12, 0.7, "Une chaîne complète, un humain qui décide", 28, WHITE, True)
    conclusion_items = [
        "Historique Amazon et flux boutique traversent le même médaillon Delta.",
        "Le champion v1 atteint F1 0,9233 sur le test étiqueté.",
        "Superset sert la modération ; Grafana sert l’exploitation.",
        "La prédiction ouvre un examen. Elle ne ferme pas le dossier.",
    ]
    box = s.shapes.add_textbox(Inches(0.7), Inches(1.9), Inches(12), Inches(2.6))
    tf = box.text_frame
    tf.word_wrap = True
    for i, item in enumerate(conclusion_items):
        p = tf.paragraphs[0] if i == 0 else tf.add_paragraph()
        p.space_after = Pt(10)
        set_run(p.add_run(), "▸  " + item, 18, RGBColor(0xD5, 0xDE, 0xE3))
    add_text(s, 0.7, 4.8, 12, 0.35, "Démonstration locale", 14, TEAL, True)
    add_text(
        s, 0.7, 5.2, 12, 1.1,
        "Superset  localhost:8088     Grafana  localhost:3001     MLflow  localhost:5001     Spark  localhost:8080\n"
        "Dépôt : github.com/OuiamErr12/TrustReview-AI-",
        16, WHITE,
    )
    footer(s, 15, TOTAL, dark=True)


def main():
    prs = Presentation()
    prs.slide_width = W
    prs.slide_height = H
    prs.core_properties.title = "TrustReview AI"
    prs.core_properties.author = "Ouiam, Wiam"
    prs.core_properties.subject = "Soutenance Big Data — détection d’avis au style suspect"
    for builder in (
        slide_title, slide_probleme, slide_objectifs, slide_donnees, slide_archi,
        slide_medaillon, slide_stream, slide_qualite, slide_ml, slide_ml_apply,
        slide_superset, slide_grafana, slide_gouv, slide_limites, slide_fin,
    ):
        builder(prs)
    OUT.parent.mkdir(parents=True, exist_ok=True)
    prs.save(OUT)
    print(f"wrote {OUT}")


if __name__ == "__main__":
    main()

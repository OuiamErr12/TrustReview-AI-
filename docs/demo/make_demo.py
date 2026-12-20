#!/usr/bin/env python3
"""Assemble a captioned demo MP4 from live UI screenshots."""
from __future__ import annotations

from pathlib import Path

import cv2
import numpy as np
from PIL import Image, ImageDraw, ImageFont

ROOT = Path(__file__).resolve().parent
FRAMES = ROOT / "frames"
OUT = ROOT / "trustreview-demo.mp4"

W, H = 1920, 1080
FPS = 30
FADE = 12  # frames

FONT_REG = "/System/Library/Fonts/Supplemental/Arial.ttf"
FONT_BOLD = "/System/Library/Fonts/Supplemental/Arial Bold.ttf"

BG = (12, 22, 38)
ACCENT = (56, 189, 168)
WHITE = (245, 247, 250)
MUTED = (176, 186, 198)
BAR = (8, 14, 24)


def font(size: int, bold: bool = False) -> ImageFont.FreeTypeFont:
    return ImageFont.truetype(FONT_BOLD if bold else FONT_REG, size)


def wrap(draw: ImageDraw.ImageDraw, text: str, fnt: ImageFont.FreeTypeFont, max_w: int) -> list[str]:
    words = text.split()
    lines: list[str] = []
    cur = ""
    for word in words:
        trial = word if not cur else f"{cur} {word}"
        if draw.textlength(trial, font=fnt) <= max_w:
            cur = trial
        else:
            if cur:
                lines.append(cur)
            cur = word
    if cur:
        lines.append(cur)
    return lines


def title_card(kicker: str, title: str, body: list[str]) -> Image.Image:
    img = Image.new("RGB", (W, H), BG)
    draw = ImageDraw.Draw(img)
    draw.rectangle((0, 0, 16, H), fill=ACCENT)
    draw.text((80, 180), kicker, font=font(28, True), fill=ACCENT)
    y = 240
    for line in wrap(draw, title, font(64, True), W - 160):
        draw.text((80, y), line, font=font(64, True), fill=WHITE)
        y += 78
    y += 24
    for para in body:
        for line in wrap(draw, para, font(32), W - 180):
            draw.text((80, y), line, font=font(32), fill=MUTED)
            y += 46
        y += 16
    return img


def screenshot_card(path: Path, caption: str, subtitle: str) -> Image.Image:
    img = Image.new("RGB", (W, H), BG)
    shot = Image.open(path).convert("RGB")
    top = 0
    bottom = 118
    avail_w, avail_h = W, H - bottom
    scale = min(avail_w / shot.width, avail_h / shot.height)
    nw, nh = int(shot.width * scale), int(shot.height * scale)
    shot = shot.resize((nw, nh), Image.Resampling.LANCZOS)
    img.paste(shot, ((W - nw) // 2, top + (avail_h - nh) // 2))
    draw = ImageDraw.Draw(img)
    draw.rectangle((0, H - bottom, W, H), fill=BAR)
    draw.rectangle((0, H - bottom, 16, H), fill=ACCENT)
    draw.text((40, H - 100), caption, font=font(30, True), fill=WHITE)
    draw.text((40, H - 56), subtitle, font=font(22), fill=MUTED)
    return img


def pil_to_bgr(img: Image.Image) -> np.ndarray:
    return cv2.cvtColor(np.array(img), cv2.COLOR_RGB2BGR)


def hold(writer: cv2.VideoWriter, frame: np.ndarray, seconds: float) -> None:
    n = max(1, int(seconds * FPS))
    for _ in range(n):
        writer.write(frame)


def fade(writer: cv2.VideoWriter, a: np.ndarray, b: np.ndarray) -> None:
    for i in range(1, FADE + 1):
        alpha = i / (FADE + 1)
        mix = cv2.addWeighted(a, 1 - alpha, b, alpha, 0)
        writer.write(mix)


def main() -> None:
    slides: list[tuple[Image.Image, float]] = [
        (
            title_card(
                "TRUSTREVIEW AI",
                "Démonstration du pipeline",
                [
                    "Un avis arrive dans la boutique. Il est capturé, transporté, scoré, puis affiché pour la modération.",
                    "Les écrans suivants viennent de l'instance locale en cours d'exécution.",
                ],
            ),
            4.5,
        ),
        (
            title_card(
                "LE PARCOURS D'UN AVIS",
                "Boutique → Gold → tableau de bord",
                [
                    "1. PostgreSQL enregistre l'avis dans la boutique.",
                    "2. Debezium capture le changement, Kafka le transporte.",
                    "3. Spark Structured Streaming score l'avis avec le modèle champion.",
                    "4. Le résultat est écrit dans Gold, puis lu par Superset et Grafana.",
                    "Le libellé utilisé partout est « avis au style suspect », jamais « faux avis ».",
                ],
            ),
            8.0,
        ),
        (
            screenshot_card(
                FRAMES / "01-superset-kpis.png",
                "Superset — TrustReview, modération",
                "5,97 k avis analysés  ·  16,9 % signalés par le modèle, non confirmés",
            ),
            5.5,
        ),
        (
            screenshot_card(
                FRAMES / "02-superset-categories.png",
                "Avis au style suspect par catégorie",
                "Toys and Games, Pet Supplies, Sports and Outdoors",
            ),
            5.0,
        ),
        (
            screenshot_card(
                FRAMES / "03-superset-monthly.png",
                "Évolution mensuelle",
                "Sur l'échantillon, aucun produit n'atteint encore le seuil n ≥ 30",
            ),
            5.0,
        ),
        (
            screenshot_card(
                FRAMES / "04-superset-boutique.png",
                "Flux temps réel de la boutique",
                "Chaque ligne est un avis scoré : statut prédit et probabilité de style suspect",
            ),
            6.5,
        ),
        (
            screenshot_card(
                FRAMES / "06-grafana.png",
                "Grafana — pipeline temps réel",
                "Débit, durée des micro-lots, latence et retard Kafka sur les dernières 24 h",
            ),
            6.0,
        ),
        (
            screenshot_card(
                FRAMES / "08-mlflow-champion.png",
                "MLflow — modèle champion",
                "trustreview-classifier, version 1, alias champion",
            ),
            5.0,
        ),
        (
            screenshot_card(
                FRAMES / "09-spark-master.png",
                "Spark Master — applications en cours",
                "trustreview-stream-reviews et trustreview-thrift sont RUNNING",
            ),
            5.0,
        ),
        (
            title_card(
                "OÙ OUVRIR LES INTERFACES",
                "Liens locaux",
                [
                    "Superset    http://localhost:8088",
                    "Grafana     http://localhost:3001",
                    "MLflow      http://localhost:5001",
                    "Spark       http://localhost:8080",
                    "Les identifiants sont dans le fichier .env local.",
                ],
            ),
            6.5,
        ),
    ]

    rendered = [(pil_to_bgr(img), dur) for img, dur in slides]
    writer = cv2.VideoWriter(str(OUT), cv2.VideoWriter_fourcc(*"avc1"), FPS, (W, H))
    if not writer.isOpened():
        writer = cv2.VideoWriter(str(OUT), cv2.VideoWriter_fourcc(*"mp4v"), FPS, (W, H))
    if not writer.isOpened():
        raise SystemExit("Impossible d'ouvrir l'encodeur vidéo")

    prev = None
    for frame, dur in rendered:
        if prev is not None:
            fade(writer, prev, frame)
        hold(writer, frame, dur)
        prev = frame
    writer.release()
    print(f"wrote {OUT} ({OUT.stat().st_size} bytes)")


if __name__ == "__main__":
    main()

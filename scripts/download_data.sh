#!/usr/bin/env bash
# Télécharge les jeux de données de TrustReview AI dans data/ (exclu de Git).
#  - Fake Reviews Dataset (OSF, Salminen et al.) : CSV complet, empreinte SHA-256 vérifiée ;
#  - Amazon Reviews 2023 (McAuley Lab) : lu en flux et échantillonné (~1 M d'avis sur 3 catégories),
#    car les 6 fichiers complets pèsent 9,01 Go compressés (mesuré le 2026-12-11).
# Usage : bash scripts/download_data.sh [TARGET_TOTAL] [CUTOFF]
set -euo pipefail
cd "$(dirname "$0")/.."

TARGET_TOTAL="${1:-1000000}"
CUTOFF="${2:-2023-01-01}"
FAKE_URL="https://osf.io/download/3vds7/"
FAKE_SHA256="ea03422988824bc917b5f7217e3867e27b597c647d5261adfae73cd7a85e1e1a"
FAKE_FILE="data/landing/fake_reviews/fake_reviews_dataset.csv"
PYTHON="${PYTHON:-python}"

mkdir -p "$(dirname "$FAKE_FILE")"
if [ ! -f "$FAKE_FILE" ]; then
  echo "Téléchargement du Fake Reviews Dataset..."
  curl -fsSL --retry 3 -o "$FAKE_FILE" "$FAKE_URL"
fi
actual=$(sha256sum "$FAKE_FILE" | cut -d' ' -f1)
if [ "$actual" != "$FAKE_SHA256" ]; then
  echo "Empreinte SHA-256 inattendue : $actual" >&2; exit 1
fi
echo "Fake Reviews Dataset OK (sha256 $actual)"

"$PYTHON" -u scripts/sample_amazon.py --target-total "$TARGET_TOTAL" --cutoff "$CUTOFF"

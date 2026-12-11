#!/usr/bin/env bash
# Météo-France, données climatologiques de base quotidiennes (RR, T, vent), fichiers 2025-2026.
#
# Télécharge le fichier de chacun des 94 départements métropolitains hors Corse dans
# $DATA_DIR/tmp/meteo/ (plusieurs dizaines de Mo, jamais envoyés sur S3), puis lance
# extract_meteo.py qui produit les fichiers bronze (budget 1 à 5 Mo).
#
# Ces fichiers sont mis à jour chaque jour par Météo-France : le SHA-256 du manifeste
# identifie la version utilisée.
#
# Usage : src/ingest/download_meteo.sh
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

BASE_URL="https://meteofrance.s3.sbg.io.cloud.ovh.net/data/synchro_ftp/BASE/QUOT"
RAW_DIR="$TMP_DIR/meteo"
mkdir -p "$RAW_DIR"

# 01 à 95 sans 20 (Corse, codée 2A/2B, hors périmètre) : 94 départements.
deps=()
for i in $(seq 1 95); do
  [[ $i -eq 20 ]] && continue
  deps+=("$(printf '%02d' "$i")")
done

echo "Météo-France : téléchargement de ${#deps[@]} fichiers départementaux"
for dep in "${deps[@]}"; do
  fetch "$BASE_URL/Q_${dep}_latest-2025-2026_RR-T-Vent.csv.gz" "$RAW_DIR/Q_${dep}_latest-2025-2026_RR-T-Vent.csv.gz"
done
echo "  $(ls "$RAW_DIR" | wc -l) fichiers, $(du -sh "$RAW_DIR" | cut -f1) compressés (non envoyés sur S3)"

python3 "$(dirname "${BASH_SOURCE[0]}")/extract_meteo.py" \
  --raw-dir "$RAW_DIR" --out-dir "$BRONZE_DIR/meteo" --year 2025

for f in "$BRONZE_DIR/meteo/meteo_2025_94stations.csv" "$BRONZE_DIR/meteo/stations_inventaire_2025.csv"; do
  manifest_add "$f" "$BASE_URL/Q_<dep>_latest-2025-2026_RR-T-Vent.csv.gz (extrait par extract_meteo.py)"
done

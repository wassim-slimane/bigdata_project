#!/usr/bin/env bash
# Consommation électrique régionale 2025 (RTE, éCO2mix consolidé et définitif) via l'API ODRÉ.
#
# Agrégation faite par l'API en blocs de 6 h (heure de Paris) : somme, min, max de la
# consommation et nombre de demi-heures n. Une ligne par région × bloc :
# 12 régions × 365 jours × 4 blocs = 17 520 lignes attendues.
#
# Usage : src/ingest/download_eco2mix.sh
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

API="https://odre.opendatasoft.com/api/explore/v2.1/catalog/datasets/eco2mix-regional-cons-def/exports/csv"
OUT="$BRONZE_DIR/eco2mix/eco2mix_regions_2025_bloc6h.csv"
EXPECTED_ROWS=17520

mkdir -p "$(dirname "$OUT")"
echo "éCO2mix : téléchargement depuis l'API ODRÉ"
curl --fail --silent --show-error --get \
     --retry 3 --retry-delay 5 --connect-timeout 20 --max-time 300 \
     --data-urlencode "delimiter=;" \
     --data-urlencode "select=code_insee_region,sum(consommation) as conso_sum,min(consommation) as conso_min,max(consommation) as conso_max,count(*) as n" \
     --data-urlencode "group_by=code_insee_region,range(date_heure, 6 hours) as bloc" \
     --data-urlencode "where=date_heure>=date'2025-01-01T00:00:00+01:00' and date_heure<date'2026-01-01T00:00:00+01:00'" \
     --data-urlencode "timezone=Europe/Paris" \
     -o "$OUT" "$API"

rows=$(( $(wc -l < "$OUT") - 1 ))
regions=$(tail -n +2 "$OUT" | cut -d';' -f1 | sort -u | wc -l)
echo "  lignes : $rows (attendu $EXPECTED_ROWS), régions : $regions (attendu 12)"
if [[ "$rows" -ne "$EXPECTED_ROWS" || "$regions" -ne 12 ]]; then
  echo "ERREUR : volume inattendu, fichier conservé pour inspection : $OUT" >&2
  exit 1
fi
manifest_add "$OUT" "$API (agrégat 6 h, 2025)"

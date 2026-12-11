#!/usr/bin/env bash
# Référentiel département → région et population (Insee, populations de référence 2023,
# en vigueur au 01/01/2026, date de référence statistique 01/01/2023).
#
# Le fichier d'ensemble (≈ 1 Mo, zip) reste dans $DATA_DIR/tmp ; seul donnees_departements.csv
# (colonnes REG, Région, DEP, Département, …, PMUN, PTOT ; ≈ 6 Ko) va en bronze, sans
# modification. Le filtrage métropole hors Corse se fait dans le pipeline.
#
# Usage : src/ingest/download_referentiel.sh
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

URL="https://www.insee.fr/fr/statistiques/fichier/8680726/ensemble.zip"
ZIP="$TMP_DIR/insee/ensemble.zip"
MEMBER="donnees_departements.csv"
OUT="$BRONZE_DIR/referentiel/insee_popref2023_departements.csv"

mkdir -p "$(dirname "$ZIP")" "$(dirname "$OUT")"
echo "Insee : téléchargement du fichier d'ensemble des populations de référence 2023"
fetch "$URL" "$ZIP"
unzip -p "$ZIP" "$MEMBER" > "$OUT"

rows=$(( $(wc -l < "$OUT") - 1 ))
header="$(head -1 "$OUT" | tr -d '\r')"
echo "  $rows départements ; en-tête : $header"
if [[ "$header" != REG\;*DEP\;*PMUN* || "$rows" -lt 96 ]]; then
  echo "ERREUR : format inattendu pour $MEMBER" >&2
  exit 1
fi
manifest_add "$OUT" "$URL ($MEMBER)"

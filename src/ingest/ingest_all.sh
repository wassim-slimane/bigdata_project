#!/usr/bin/env bash
# Enchaîne l'ingestion complète : référentiel Insee, éCO2mix, Météo-France, puis
# (optionnellement) envoi vers s3://$BUCKET/$BRONZE_PREFIX/.
#
# Sans option, rien n'est envoyé sur S3 : les fichiers bronze sont produits dans
# $DATA_DIR/bronze/ (défaut data/bronze/), avec MANIFEST.tsv (taille + SHA-256).
#
# Usage :
#   src/ingest/ingest_all.sh             téléchargement + contrôles, local seulement
#   src/ingest/ingest_all.sh --upload    idem, puis envoi vers S3 (BUCKET requis)
set -euo pipefail
HERE="$(dirname "${BASH_SOURCE[0]}")"
source "$HERE/common.sh"

UPLOAD=0
case "${1:-}" in
  "") ;;
  --upload) UPLOAD=1 ;;
  -h|--help) sed -n '2,10p' "$0"; exit 0 ;;
  *) echo "Option inconnue : $1 (voir --help)" >&2; exit 2 ;;
esac

if (( UPLOAD )); then
  # Échec immédiat plutôt qu'après les téléchargements.
  : "${BUCKET:?Variable BUCKET absente (voir .env.example)}"
  : "${AWS_S3_ENDPOINT:?Variable AWS_S3_ENDPOINT absente (fournie par Onyxia)}"
fi

echo "=== Ingestion démarrée le $(date -u '+%Y-%m-%dT%H:%M:%SZ'), DATA_DIR=$DATA_DIR"
echo "=== 1/3 Référentiel Insee";  "$HERE/download_referentiel.sh"
echo "=== 2/3 éCO2mix";            "$HERE/download_eco2mix.sh"
echo "=== 3/3 Météo-France";       "$HERE/download_meteo.sh"

echo "=== Fichiers bronze"
(cd "$BRONZE_DIR" && ls -l */*.csv && sha256sum */*.csv)
echo "Taille totale : $(du -cb "$BRONZE_DIR" --exclude=MANIFEST.tsv | tail -1 | cut -f1) octets (budget 1 à 5 Mo)"

if (( UPLOAD )); then
  echo "=== Envoi vers S3"
  "$HERE/upload_bronze.sh"
else
  echo "=== Envoi S3 non demandé (relancer avec --upload, ou src/ingest/upload_bronze.sh)"
fi

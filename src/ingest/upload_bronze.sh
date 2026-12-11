#!/usr/bin/env bash
# Envoie $DATA_DIR/bronze/ (fichiers bruts retenus + MANIFEST.tsv) vers s3://$BUCKET/$BRONZE_PREFIX/.
#
# Prérequis : identifiants S3 Onyxia valides (« Mon compte » → renouveler avant un run),
# variables BUCKET et AWS_S3_ENDPOINT (voir .env.example). Client : s5cmd si présent,
# sinon AWS CLI.
#
# Usage : src/ingest/upload_bronze.sh
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

: "${BUCKET:?Variable BUCKET absente (voir .env.example)}"
: "${AWS_S3_ENDPOINT:?Variable AWS_S3_ENDPOINT absente (fournie par Onyxia)}"
BRONZE_PREFIX="${BRONZE_PREFIX:-bronze}"
DEST="s3://$BUCKET/$BRONZE_PREFIX"
ENDPOINT_URL="$AWS_S3_ENDPOINT"
[[ "$ENDPOINT_URL" == http* ]] || ENDPOINT_URL="https://$ENDPOINT_URL"

if [[ ! -f "$MANIFEST" ]]; then
  echo "ERREUR : $MANIFEST absent, lancer d'abord les scripts download_*.sh" >&2
  exit 1
fi

echo "Contrôle des SHA-256 locaux avant envoi"
tail -n +2 "$MANIFEST" | awk -F'\t' '{print $5 "  " $1}' | (cd "$BRONZE_DIR" && sha256sum --check --strict)
echo "Taille totale : $(du -cb "$BRONZE_DIR" --exclude=MANIFEST.tsv | tail -1 | cut -f1) octets (budget 1 à 5 Mo)"

echo "Envoi vers $DEST/"
if command -v s5cmd >/dev/null; then
  S3_ENDPOINT_URL="$ENDPOINT_URL" s5cmd cp "$BRONZE_DIR/" "$DEST/"
  S3_ENDPOINT_URL="$ENDPOINT_URL" s5cmd ls "$DEST/*"
else
  aws s3 cp --recursive --only-show-errors --endpoint-url "$ENDPOINT_URL" "$BRONZE_DIR/" "$DEST/"
  aws s3 ls --recursive --endpoint-url "$ENDPOINT_URL" "$DEST/"
fi

# Fonctions communes aux scripts d'ingestion (à sourcer, pas à exécuter).
#
# Variables :
#   DATA_DIR  dossier local des données (défaut : data/ à la racine du dépôt, non versionné)
#
# Arborescence produite :
#   $DATA_DIR/tmp/      fichiers sources complets (jamais envoyés sur S3)
#   $DATA_DIR/bronze/   fichiers bruts retenus, envoyés tels quels sur S3

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
DATA_DIR="${DATA_DIR:-$REPO_ROOT/data}"
TMP_DIR="$DATA_DIR/tmp"
BRONZE_DIR="$DATA_DIR/bronze"
MANIFEST="$BRONZE_DIR/MANIFEST.tsv"

# Téléchargement avec échec explicite, reprises et délai maximal.
fetch() {
  local url="$1" out="$2"
  curl --fail --silent --show-error --location \
       --retry 3 --retry-delay 5 --connect-timeout 20 --max-time 300 \
       -o "$out" "$url"
}

# Enregistre un fichier bronze dans le manifeste : chemin, source, date, taille, SHA-256.
# Une ligne existante pour le même fichier est remplacée.
manifest_add() {
  local file="$1" source="$2"
  local rel="${file#"$BRONZE_DIR"/}"
  local size sha now
  size="$(stat -c %s "$file")"
  sha="$(sha256sum "$file" | cut -d' ' -f1)"
  now="$(date -u '+%Y-%m-%dT%H:%M:%SZ')"
  mkdir -p "$BRONZE_DIR"
  if [[ ! -f "$MANIFEST" ]]; then
    printf 'fichier\tsource\ttelecharge_utc\toctets\tsha256\n' > "$MANIFEST"
  fi
  grep -v -P "^\Q$rel\E\t" "$MANIFEST" > "$MANIFEST.tmp" || true
  printf '%s\t%s\t%s\t%s\t%s\n' "$rel" "$source" "$now" "$size" "$sha" >> "$MANIFEST.tmp"
  mv "$MANIFEST.tmp" "$MANIFEST"
  printf '  %-45s %10s octets  sha256=%s\n' "$rel" "$size" "$sha"
}

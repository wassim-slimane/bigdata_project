#!/usr/bin/env bash
# Lance une commande et produit une preuve d'exécution exploitable.
#
# Usage : src/tools/evidence.sh <NN_nom> -- <commande> [args...]
# Exemple : src/tools/evidence.sh 03_s3_bronze -- s5cmd ls "s3://$BUCKET/bronze/*"
#
# - Affiche un en-tête : date/heure, namespace Kubernetes, pod (hostname), utilisateur.
# - Duplique toute la sortie dans evidence/logs/<NN_nom>.log.
# - Renvoie le code de sortie de la commande.
# Ne jamais afficher les variables d'environnement : elles contiennent les identifiants S3.
set -uo pipefail

if [[ $# -lt 3 || "$2" != "--" ]]; then
  echo "Usage : $0 <NN_nom> -- <commande> [args...]" >&2
  exit 2
fi

name="$1"
shift 2

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
log_dir="$repo_root/evidence/logs"
log_file="$log_dir/${name}.log"
mkdir -p "$log_dir"

namespace="$(kubectl config view --minify -o jsonpath='{..namespace}' 2>/dev/null || true)"
namespace="${namespace:-${KUBERNETES_NAMESPACE:-inconnu}}"

{
  echo "=================================================================="
  echo "PREUVE      : $name"
  echo "Date/heure  : $(date '+%d/%m/%Y %H:%M:%S %Z')"
  echo "Namespace   : $namespace"
  echo "Pod (host)  : $(hostname)"
  echo "Utilisateur : $(whoami)"
  echo "Commande    : $*"
  echo "=================================================================="
} | tee "$log_file"

"$@" 2>&1 | tee -a "$log_file"
status=${PIPESTATUS[0]}

{
  echo "=================================================================="
  echo "Fin         : $(date '+%d/%m/%Y %H:%M:%S %Z') — code de sortie $status"
  echo "Log         : evidence/logs/${name}.log"
  echo "À FAIRE     : capture d'écran → evidence/${name}.png, commit"
  echo "=================================================================="
} | tee -a "$log_file"

exit "$status"

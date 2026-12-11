#!/usr/bin/env bash
# Lance un script PySpark en local, sobre en mémoire (service Onyxia limité à 2 Go de RAM).
#
# - Spark local sur 1 cœur, sans interface web, tas JVM du driver limité (SPARK_DRIVER_MEMORY,
#   512m par défaut, minimum accepté par Spark ≈ 450m) : aucun pod executor n'est créé sur Kubernetes.
# - Metaspace 320m (le client S3A charge beaucoup de classes ; 192m provoquait un
#   OutOfMemoryError: Metaspace) et génération de code désactivée pour limiter les classes créées.
# - Garde-fou : si la mémoire anonyme du conteneur dépasse MEM_LIMIT_MB (1700 par défaut),
#   Spark est arrêté avant que le conteneur ne soit tué.
#
# Usage : src/spark/run_local.sh src/spark/bronze_to_silver.py [options du script]
set -uo pipefail

SPARK_DRIVER_MEMORY="${SPARK_DRIVER_MEMORY:-512m}"
MEM_LIMIT_MB="${MEM_LIMIT_MB:-1700}"
CGROUP_STAT=/sys/fs/cgroup/memory.stat

anon_mb() {
  [[ -r "$CGROUP_STAT" ]] || { echo 0; return; }
  awk '$1 == "anon" { printf "%d", $2 / 1048576 }' "$CGROUP_STAT"
}

setsid spark-submit \
  --master "local[1]" \
  --driver-memory "$SPARK_DRIVER_MEMORY" \
  --conf spark.ui.enabled=false \
  --conf spark.sql.shuffle.partitions=2 \
  --conf spark.dynamicAllocation.enabled=false \
  --conf spark.sql.codegen.wholeStage=false \
  --conf "spark.driver.extraJavaOptions=-XX:+UseSerialGC -XX:MaxMetaspaceSize=320m -XX:ReservedCodeCacheSize=64m -XX:ActiveProcessorCount=1" \
  "$@" &
pid=$!

peak=0
while kill -0 "$pid" 2>/dev/null; do
  now="$(anon_mb)"
  (( now > peak )) && peak=$now
  if (( now > MEM_LIMIT_MB )); then
    echo "ARRÊT : mémoire du conteneur ${now} Mo > ${MEM_LIMIT_MB} Mo, Spark interrompu" >&2
    kill -TERM -- "-$pid" 2>/dev/null; sleep 3; kill -KILL -- "-$pid" 2>/dev/null
    wait "$pid" 2>/dev/null
    exit 137
  fi
  sleep 1
done
wait "$pid"
status=$?
echo "Mémoire anonyme du conteneur, pic observé : ${peak} Mo (limite de garde ${MEM_LIMIT_MB} Mo)"
exit "$status"

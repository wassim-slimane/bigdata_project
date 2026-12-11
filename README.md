# Thermosensibilité de la consommation électrique régionale — France 2025

## Auteurs

- BAN Abdullah
- SLIMANE Wassim

## Prérequis

- Service Onyxia **vscode-pyspark** (image `inseefrlab/onyxia-vscode-pyspark:py3.14.7-spark4.3.0` : Python 3.14, Spark 4.3, `hadoop-aws`), avec le rôle Kubernetes `admin` ; outils `s5cmd`, `duckdb`, `kubectl`, `git`.
- Identifiants S3 Onyxia valides (« Mon compte » → « Connexion au stockage », à renouveler avant chaque exécution).
- Droits Kubernetes, chaque commande doit répondre `yes` : `kubectl auth can-i create pods` ; `kubectl auth can-i create jobs`.

## Dataset

| Source | URL | Licence | Téléchargé le | Taille (bronze) |
|---|---|---|---|---|
| éCO2mix régional consolidé et définitif (RTE), 12 régions, 2025, agrégé par l'API en blocs de 6 h | https://odre.opendatasoft.com/explore/dataset/eco2mix-regional-cons-def/ | Licence Ouverte v2.0 | 11/12/2026 | 1 367 830 o |
| Données climatologiques de base quotidiennes (Météo-France), 2025, 1 station par département | https://www.data.gouv.fr/datasets/donnees-climatologiques-de-base-quotidiennes | Licence Ouverte v2.0 | 11/12/2026 | 1 373 934 o + inventaire 124 916 o |
| Populations de référence 2023 par département (Insee) | https://www.insee.fr/fr/statistiques/8680740 | Licence Ouverte v2.0 | 11/12/2026 | 5 753 o |

Total des données brutes : 2 872 433 octets (≈ 2,87 Mo). URL exactes, dates UTC et SHA-256 : `bronze/MANIFEST.tsv`.

## Problématique

De combien de MW la consommation d'électricité des 12 régions métropolitaines (hors Corse) augmente-t-elle par degré de baisse de la température en 2025 (thermosensibilité) ? Comment cet effet et la consommation par habitant varient-ils entre régions, types de jour et blocs de 6 h ? Le résultat est recalculé indépendamment avec DuckDB sur les fichiers bruts.

## Chemins S3

`BUCKET` = `<namespace>/thermo` (ex. `user-xxx/thermo`), jamais écrit en dur dans le code.

- Brut : `s3://$BUCKET/bronze/{eco2mix,meteo,referentiel}/` + `MANIFEST.tsv`
- Traité : `s3://$BUCKET/silver/` (Parquet, données nettoyées + `rejects`), `s3://$BUCKET/gold/` (modèle en étoile + indicateurs `kpi_*`)

## Reproduction

Depuis la racine du dépôt, dans un terminal du service Onyxia. Chaque étape peut être relancée seule : elle réécrit ses sorties.

```bash
export BUCKET=<namespace>/thermo
export S3_ENDPOINT_URL="https://$AWS_S3_ENDPOINT"
# 1. Ingestion locale → data/bronze/ (non versionné), manifeste SHA-256 ; 94 fichiers météo ≈ 34 Mo restent dans data/tmp/
src/ingest/download_referentiel.sh && src/ingest/download_eco2mix.sh && src/ingest/download_meteo.sh
(cd data/bronze && ls -l */* && sha256sum */*)        # ≈ 2,87 Mo, empreintes à comparer au manifeste
# 2. Envoi vers bronze (variante qui revérifie les SHA-256 : src/ingest/upload_bronze.sh)
s5cmd cp "data/bronze/" "s3://$BUCKET/bronze/" && s5cmd ls "s3://$BUCKET/bronze/*"
# 3. Pipeline Spark dans le pod du service (Spark local, mémoire limitée)
src/spark/run_local.sh src/spark/bronze_to_silver.py  # logs « QUALITE | » : 24 blocs DST, 190 + 19 stations exclues
src/spark/run_local.sh src/spark/silver_to_gold.py
s5cmd ls "s3://$BUCKET/silver/*" && s5cmd ls "s3://$BUCKET/gold/*"
```

**4. Même pipeline en Job Kubernetes** (`k8s/`) : ConfigMap des paramètres, Secret des identifiants S3 (créé depuis les variables du service, jamais versionné), Job qui clone ce dépôt et lance les deux étapes.

```bash
sed -e "s#<BUCKET>#$BUCKET#" -e "s#<AWS_S3_ENDPOINT>#$AWS_S3_ENDPOINT#" k8s/configmap.yaml | kubectl apply -f -
kubectl delete secret thermo-s3 --ignore-not-found
kubectl create secret generic thermo-s3 --from-literal=AWS_ACCESS_KEY_ID="$AWS_ACCESS_KEY_ID" \
  --from-literal=AWS_SECRET_ACCESS_KEY="$AWS_SECRET_ACCESS_KEY" --from-literal=AWS_SESSION_TOKEN="$AWS_SESSION_TOKEN"
kubectl delete job thermo-pipeline --ignore-not-found && kubectl apply -f k8s/job-pipeline.yaml
kubectl get pods,jobs -l app=thermo-pipeline && kubectl logs -f job/thermo-pipeline
```

Le quota du namespace (4 CPU / 4 Gi, dont la moitié prise par le service VSCode) impose Spark en mode local dans un seul pod (limites 1 CPU / 2 Gi ; pic mesuré ≈ 1,6 Go) ; une seule étape : modifier `PIPELINE_STEPS` dans la ConfigMap.

**5. Vérification indépendante** (DuckDB, SQL direct sur les fichiers bruts, sans le code Spark) : `duckdb < src/verify/verify_duckdb.sql` → contrôles (17 520 blocs, 24 incomplets), thermosensibilité par région (`regr_slope`) et consommation par habitant, puis comparaison côte à côte avec le gold de Spark lu sur S3 (`gold/kpi_thermosensitivity`, `gold/kpi_conso_per_capita`) :

```bash
duckdb -c "SET VARIABLE gold = 's3://$BUCKET/gold'" -c ".read src/verify/verify_duckdb.sql" -c ".read src/verify/compare_gold.sql"
```

Résultat du 11/12/2026 : écart nul (< 10⁻⁶) pour les 12 régions, mêmes nombres d'observations.

Reproductibilité constatée : deux ingestions indépendantes (11/12/2026, deux namespaces, 16 h d'écart) donnent les mêmes SHA-256 ; les fichiers Météo-France `latest` changent chaque jour, mais seules les lignes 2026 sont modifiées.

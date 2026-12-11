# Thermosensibilité de la consommation électrique régionale — France 2025

## Auteurs

- BAN Abdullah
- SLIMANE Wassim

## Prérequis

À compléter (service Onyxia utilisé, versions Spark / Python, outils : uv, s5cmd, DuckDB).

Droits Kubernetes : le compte du service doit pouvoir créer des pods et des Jobs dans son namespace (rôle `admin` du service Onyxia). Vérification, chaque commande doit répondre `yes` :

```bash
kubectl auth can-i create pods
kubectl auth can-i create jobs
```

## Dataset

| Source | URL | Licence | Téléchargé le | Taille |
|---|---|---|---|---|
| éCO2mix régional (RTE) | https://odre.opendatasoft.com/explore/dataset/eco2mix-regional-cons-def/ | Licence Ouverte v2.0 | JJ/MM/AAAA | 1,37 Mo |
| Données climatologiques de base quotidiennes (Météo-France) | https://www.data.gouv.fr/datasets/donnees-climatologiques-de-base-quotidiennes | Licence Ouverte v2.0 | JJ/MM/AAAA | 1,41 Mo |
| Découpage administratif et population | https://geo.api.gouv.fr | à vérifier | JJ/MM/AAAA | ≈ 0,01 Mo |

## Problématique

À compléter (3 phrases maximum).

## Chemins S3

- Brut : `s3://<BUCKET>/bronze/{eco2mix,meteo,referentiel}/`
- Traité : `s3://<BUCKET>/silver/`, `s3://<BUCKET>/gold/`

## Reproduction

Toutes les commandes se lancent depuis la racine du dépôt.

### 1. Ingestion des données brutes (local)

Chaque script télécharge une source, écrit les fichiers retenus dans `data/bronze/` (non versionné) et les inscrit dans `data/bronze/MANIFEST.tsv` (chemin, URL, date UTC, taille, SHA-256).

```bash
src/ingest/download_referentiel.sh   # Insee : 100 départements, 5 753 octets
src/ingest/download_eco2mix.sh       # éCO2mix : 17 520 lignes, 12 régions
src/ingest/download_meteo.sh         # Météo-France : 94 fichiers (≈ 34 Mo, restent dans data/tmp/), 94 stations retenues
```

Contrôle de la taille (budget 1 à 5 Mo, ≈ 2,87 Mo attendus) et des empreintes :

```bash
cd data/bronze
ls -l */*
sha256sum */*
cd ../..
```

Reproductibilité constatée : deux exécutions indépendantes, le 11/12/2026 à 16 h d'intervalle et dans deux namespaces différents, donnent les mêmes SHA-256 pour les 4 fichiers. Les fichiers Météo-France `latest` sont mis à jour chaque jour, mais seules les lignes 2026 changent ; l'extraction ne conserve que 2025.

### 2. Envoi vers la couche bronze sur S3

Remplacer `<namespace>` par l'identifiant de son bucket Onyxia (ex. `user-xxx`). Les identifiants S3 sont fournis par le service Onyxia ; en cas d'erreur `ExpiredToken` / `AccessDenied`, les renouveler (« Mon compte » → « Connexion au stockage »).

```bash
export BUCKET=<namespace>/thermo
export S3_ENDPOINT_URL="https://$AWS_S3_ENDPOINT"
s5cmd cp "data/bronze/" "s3://$BUCKET/bronze/"
s5cmd ls "s3://$BUCKET/bronze/*"
```

Résultat attendu : 5 objets (`MANIFEST.tsv` et les 4 fichiers ci-dessus, mêmes tailles).
Variante qui revérifie les SHA-256 du manifeste avant l'envoi : `src/ingest/upload_bronze.sh`.

À compléter : pipeline Spark, vérification.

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

À compléter : commandes pas à pas, relance, vérification.

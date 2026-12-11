-- Vérification indépendante avec DuckDB, directement sur les fichiers bruts (couche bronze).
--
-- Recalcule, sans le code ni les tables du pipeline Spark :
--   1. la thermosensibilité de chaque région : pente de la consommation moyenne d'un bloc de 6 h
--      (MW) sur la température moyenne régionale du jour (°C), par regr_slope ;
--   2. la consommation annuelle par habitant (MWh / hab.).
-- Mêmes définitions que le gold (src/sql/gold/09_ et 11_), méthode et outil différents :
--   - consommation moyenne d'un bloc = conso_sum / n ; énergie (MWh) = conso_sum × 0,5 ;
--   - bloc incomplet (changement d'heure) : n différent du nombre de demi-heures de la durée
--     réelle du bloc, calculée par DuckDB à partir des bornes avec fuseau horaire ;
--   - température régionale du jour = moyenne des TM des stations pondérée par la population
--     municipale (PMUN) de leur département, stations à TN, TX et TM toutes renseignées ;
--   - régime de chauffage : TM régionale < tm_max (15 °C par défaut, comme TM_MAX côté Spark) ;
--   - population régionale = somme des PMUN des départements (Insee, populations de référence 2023).
--
-- Usage, depuis la racine du dépôt, après les scripts src/ingest/download_*.sh :
--   duckdb < src/verify/verify_duckdb.sql
-- Autre emplacement des fichiers bruts (dossier local ou s3://<BUCKET>/bronze avec httpfs) :
--   modifier la variable bronze ci-dessous.

SET VARIABLE bronze = 'data/bronze';
SET VARIABLE tm_max = 15;

-- Consommation : un bloc de 6 h par ligne ; bornes au format « [début, fin[ » avec décalage horaire.
-- La borne de fin publiée garde le décalage du début, fausse les jours de changement d'heure :
-- la durée réelle est recalculée de l'heure locale de début à début + 6 h, en heure de Paris.
CREATE OR REPLACE TEMP VIEW energie AS
WITH brut AS (
  SELECT
    printf('%02d', code_insee_region::INT) AS code_region,
    timezone('Europe/Paris', substr(bloc, 2, 19)::TIMESTAMP) AS debut,
    timezone('Europe/Paris', substr(bloc, 2, 19)::TIMESTAMP + INTERVAL 6 HOUR) AS fin,
    substr(bloc, 2, 10)::DATE AS jour_local,
    conso_sum, n
  FROM read_csv(getvariable('bronze') || '/eco2mix/eco2mix_regions_2025_bloc6h.csv',
                delim = ';', header = true,
                columns = {'code_insee_region': 'VARCHAR', 'bloc': 'VARCHAR', 'conso_sum': 'BIGINT',
                           'conso_min': 'BIGINT', 'conso_max': 'BIGINT', 'n': 'INTEGER'})
)
SELECT
  code_region, jour_local, debut, conso_sum, n,
  CAST(epoch(fin) - epoch(debut) AS INTEGER) // 1800 AS n_attendu,
  conso_sum / n AS conso_moy_mw,
  conso_sum * 0.5 AS energie_mwh
FROM brut;

-- Départements de métropole hors Corse présents dans la consommation, avec leur population.
CREATE OR REPLACE TEMP VIEW departements AS
SELECT printf('%02d', REG::INT) AS code_region, DEP AS code_dep, PMUN::BIGINT AS pop
FROM read_csv(getvariable('bronze') || '/referentiel/insee_popref2023_departements.csv',
              delim = ';', header = true, all_varchar = true)
WHERE printf('%02d', REG::INT) IN (SELECT DISTINCT code_region FROM energie)
  AND DEP NOT IN ('2A', '2B');

CREATE OR REPLACE TEMP VIEW regions AS
SELECT code_region, sum(pop) AS population FROM departements GROUP BY code_region;

-- Température régionale du jour, pondérée par la population du département de chaque station.
CREATE OR REPLACE TEMP VIEW temperature AS
SELECT d.code_region, strptime(m.AAAAMMJJ, '%Y%m%d')::DATE AS jour,
       sum(d.pop * m.TM) / sum(d.pop) AS tm
FROM read_csv(getvariable('bronze') || '/meteo/meteo_2025_94stations.csv',
              delim = ';', header = true,
              types = {'NUM_POSTE': 'VARCHAR', 'AAAAMMJJ': 'VARCHAR'}) m
JOIN read_csv(getvariable('bronze') || '/meteo/stations_inventaire_2025.csv',
              delim = ';', header = true, encoding = 'latin-1',
              types = {'NUM_POSTE': 'VARCHAR', 'DEP': 'VARCHAR'}) s USING (NUM_POSTE)
JOIN departements d ON d.code_dep = s.DEP
WHERE m.TN IS NOT NULL AND m.TX IS NOT NULL AND m.TM IS NOT NULL
GROUP BY ALL;

-- Contrôles de cohérence (attendus : 17 520 blocs, 24 incomplets, 12 régions, 94 départements).
SELECT 'blocs lus' AS controle, count(*) AS valeur FROM energie
UNION ALL SELECT 'blocs incomplets (changement d''heure)', count(*) FILTER (WHERE n <> n_attendu) FROM energie
UNION ALL SELECT 'régions', count(*) FROM regions
UNION ALL SELECT 'départements', count(*) FROM departements
UNION ALL SELECT 'jours-régions avec température', count(*) FROM temperature;

-- 1. Thermosensibilité par région, tous jours et tous blocs confondus (régime de chauffage).
.print '== Thermosensibilité (MW de plus par °C de baisse), TM régionale < tm_max'
SELECT
  e.code_region,
  count(*) AS n_obs,
  round(-regr_slope(e.conso_moy_mw, t.tm), 2) AS thermosensibilite_mw_par_c,
  round(-regr_slope(e.conso_moy_mw, t.tm) * 1e6 / r.population, 2) AS mw_par_c_par_million_hab,
  round(regr_r2(e.conso_moy_mw, t.tm), 4) AS r2
FROM energie e
JOIN temperature t ON t.code_region = e.code_region AND t.jour = e.jour_local
JOIN regions r ON r.code_region = e.code_region
WHERE e.n = e.n_attendu AND t.tm < getvariable('tm_max')
GROUP BY e.code_region, r.population
ORDER BY e.code_region;

-- 2. Consommation annuelle par habitant (tous les blocs, y compris ceux du changement d'heure).
.print '== Consommation annuelle par habitant'
SELECT
  e.code_region,
  r.population,
  round(sum(e.energie_mwh)) AS energie_mwh,
  round(sum(e.energie_mwh) / r.population, 4) AS mwh_par_hab,
  round(avg(e.conso_moy_mw) * 1e6 / r.population, 2) AS w_moy_par_hab
FROM energie e
JOIN regions r USING (code_region)
GROUP BY e.code_region, r.population
ORDER BY e.code_region;

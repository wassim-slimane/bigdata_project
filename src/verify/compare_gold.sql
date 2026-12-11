-- Comparaison côte à côte : résultats Spark (gold, Parquet sur S3) et recalcul DuckDB (fichiers bruts).
--
-- Usage, depuis la racine du dépôt, après verify_duckdb.sql (mêmes fichiers bruts dans data/bronze) :
--   duckdb -c "SET VARIABLE gold = 's3://$BUCKET/gold'" -c ".read src/verify/verify_duckdb.sql" \
--          -c ".read src/verify/compare_gold.sql"
-- Identifiants S3 lus dans les variables d'environnement AWS_* du service Onyxia (jamais affichés).

INSTALL httpfs;
LOAD httpfs;
CREATE OR REPLACE SECRET s3_onyxia (
  TYPE s3, PROVIDER credential_chain, CHAIN 'env',
  ENDPOINT getenv('AWS_S3_ENDPOINT'), URL_STYLE 'path', REGION 'us-east-1'
);

.print '== Thermosensibilité (MW/°C) : Spark (gold) vs DuckDB (bruts), tous jours et blocs'
WITH spark AS (
  SELECT code_region, nom_region, n_obs, thermosensibilite_mw_par_c AS mw_c, r2
  FROM read_parquet(getvariable('gold') || '/kpi_thermosensitivity/*.parquet')
  WHERE type_jour = 'tous' AND bloc = 'tous'
),
duck AS (
  SELECT e.code_region, count(*) AS n_obs, -regr_slope(e.conso_moy_mw, t.tm) AS mw_c
  FROM energie e
  JOIN temperature t ON t.code_region = e.code_region AND t.jour = e.jour_local
  WHERE e.n = e.n_attendu AND t.tm < getvariable('tm_max')
  GROUP BY e.code_region
)
SELECT s.code_region, s.nom_region,
       s.n_obs AS n_spark, d.n_obs AS n_duckdb,
       round(s.mw_c, 2) AS spark_mw_c, round(d.mw_c, 2) AS duckdb_mw_c,
       round(abs(s.mw_c - d.mw_c), 6) AS ecart
FROM spark s JOIN duck d USING (code_region)
ORDER BY s.code_region;

.print '== Consommation par habitant (MWh/hab.) : Spark (gold) vs DuckDB (bruts)'
WITH spark AS (
  SELECT code_region, nom_region, mwh_par_hab
  FROM read_parquet(getvariable('gold') || '/kpi_conso_per_capita/*.parquet')
),
duck AS (
  SELECT e.code_region, sum(e.energie_mwh) / any_value(r.population) AS mwh_par_hab
  FROM energie e JOIN regions r USING (code_region)
  GROUP BY e.code_region
)
SELECT s.code_region, s.nom_region,
       round(s.mwh_par_hab, 4) AS spark_mwh_hab, round(d.mwh_par_hab, 4) AS duckdb_mwh_hab,
       round(abs(s.mwh_par_hab - d.mwh_par_hab), 8) AS ecart
FROM spark s JOIN duck d USING (code_region)
ORDER BY s.code_region;

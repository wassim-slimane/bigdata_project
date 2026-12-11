-- kpi_thermosensitivity : pente consommation / température (MW par °C), par région, type de jour
-- et bloc, plus les agrégats « tous ». Pente = covar_pop / var_pop (= regr_slope en DuckDB).
-- Périmètre : blocs complets (hors changement d'heure), TM régionale connue et < {{TM_MAX}} °C
-- (régime de chauffage). thermosensibilite = − pente : MW de plus par degré de baisse.
WITH obs AS (
  SELECT f.code_region, d.type_jour, b.libelle AS bloc, f.conso_moy_mw AS y, f.tm AS x
  FROM fact_energy_weather_block f
  JOIN dim_date d ON f.date = d.date
  JOIN dim_block b ON f.bloc = b.bloc
  WHERE NOT f.is_incomplete AND f.tm IS NOT NULL AND f.tm < {{TM_MAX}}
),
agg AS (
  SELECT
    code_region,
    coalesce(type_jour, 'tous') AS type_jour,
    coalesce(bloc, 'tous') AS bloc,
    count(*) AS n_obs,
    covar_pop(y, x) / var_pop(x) AS pente_mw_par_c,
    power(corr(y, x), 2) AS r2
  FROM obs
  GROUP BY GROUPING SETS ((code_region), (code_region, type_jour), (code_region, bloc), (code_region, type_jour, bloc))
)
SELECT
  a.code_region, r.nom_region, a.type_jour, a.bloc, a.n_obs,
  a.pente_mw_par_c,
  -a.pente_mw_par_c AS thermosensibilite_mw_par_c,
  -a.pente_mw_par_c * 1e6 / r.population AS thermosensibilite_mw_par_c_par_million_hab,
  a.r2,
  {{TM_MAX}} AS tm_max_c
FROM agg a
JOIN dim_region r ON a.code_region = r.code_region

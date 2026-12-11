-- kpi_conso_per_capita : consommation annuelle par habitant et puissance moyenne par habitant.
-- Tous les blocs (l'énergie des blocs du changement d'heure est celle publiée par RTE).
SELECT
  e.code_region, r.nom_region, r.population,
  sum(e.energie_mwh) AS energie_mwh,
  sum(e.energie_mwh) / r.population AS mwh_par_hab,
  avg(e.conso_moy_mw) * 1e6 / r.population AS w_moy_par_hab
FROM fact_energy_block e
JOIN dim_region r ON e.code_region = r.code_region
GROUP BY e.code_region, r.nom_region, r.population

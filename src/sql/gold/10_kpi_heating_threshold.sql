-- kpi_heating_threshold : consommation moyenne par tranche de 1 °C de TM régionale (blocs
-- complets, jours ouvrés). La rupture de pente se lit sur cette courbe (seuil de chauffage).
SELECT
  f.code_region, r.nom_region,
  CAST(floor(f.tm) AS INT) AS tranche_tm_c,
  count(*) AS n_obs,
  avg(f.conso_moy_mw) AS conso_moy_mw,
  avg(f.conso_w_par_hab) AS conso_w_par_hab
FROM fact_energy_weather_block f
JOIN dim_date d ON f.date = d.date
JOIN dim_region r ON f.code_region = r.code_region
WHERE NOT f.is_incomplete AND f.tm IS NOT NULL AND d.type_jour = 'ouvré'
GROUP BY f.code_region, r.nom_region, CAST(floor(f.tm) AS INT)

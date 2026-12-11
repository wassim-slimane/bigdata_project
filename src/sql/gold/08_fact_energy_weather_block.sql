-- fact_energy_weather_block : table d'analyse région × jour × bloc.
-- Météo régionale = moyenne des stations pondérée par la population de leur département, sur les
-- départements où la mesure existe ce jour-là (poids renormalisés) ; couverture = part de la
-- population régionale couverte par la mesure.
WITH st AS (
  SELECT d.code_region, w.date, d.population AS pop, w.tn, w.tx, w.tm, w.rr, w.ffm, w.temp_complete
  FROM fact_weather_station_day w
  JOIN dim_station s ON w.num_poste = s.num_poste
  JOIN dim_departement d ON s.code_departement = d.code_departement
),
meteo AS (
  SELECT
    st.code_region, st.date,
    sum(CASE WHEN temp_complete THEN pop * tm END) / sum(CASE WHEN temp_complete THEN pop END) AS tm,
    sum(CASE WHEN temp_complete THEN pop * tn END) / sum(CASE WHEN temp_complete THEN pop END) AS tn,
    sum(CASE WHEN temp_complete THEN pop * tx END) / sum(CASE WHEN temp_complete THEN pop END) AS tx,
    sum(CASE WHEN rr IS NOT NULL THEN pop * rr END) / sum(CASE WHEN rr IS NOT NULL THEN pop END) AS rr,
    sum(CASE WHEN rr >= 1 THEN pop ELSE 0 END) / sum(CASE WHEN rr IS NOT NULL THEN pop END) AS part_pop_pluie,
    sum(CASE WHEN ffm IS NOT NULL THEN pop * ffm END) / sum(CASE WHEN ffm IS NOT NULL THEN pop END) AS ffm,
    sum(CASE WHEN temp_complete THEN pop ELSE 0 END) / max(r.population) AS couverture_temp,
    sum(CASE WHEN ffm IS NOT NULL THEN pop ELSE 0 END) / max(r.population) AS couverture_vent
  FROM st
  JOIN dim_region r ON st.code_region = r.code_region
  GROUP BY st.code_region, st.date
)
SELECT
  e.code_region, e.date, e.bloc, e.is_incomplete,
  e.conso_moy_mw, e.conso_min AS conso_min_mw, e.conso_max AS conso_max_mw, e.energie_mwh,
  e.conso_moy_mw * 1e6 / r.population AS conso_w_par_hab,
  m.tm, m.tn, m.tx, m.rr, m.part_pop_pluie, m.ffm,
  greatest(0, 17 - m.tm) AS dju_17,
  greatest(0, 15 - m.tm) AS dju_15,
  coalesce(m.couverture_temp, 0) AS couverture_temp,
  coalesce(m.couverture_vent, 0) AS couverture_vent
FROM fact_energy_block e
JOIN dim_region r ON e.code_region = r.code_region
LEFT JOIN meteo m ON e.code_region = m.code_region AND e.date = m.date

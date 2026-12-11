-- fact_weather_station_day : station × jour (stations retenues), indicateurs qualité conservés.
SELECT num_poste, date, tn, tx, tm, rr, ffm, temp_complete, tm_hors_tn_tx
FROM weather_station_day_clean

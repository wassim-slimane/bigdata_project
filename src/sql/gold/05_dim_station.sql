-- dim_station : la station retenue de chaque département.
SELECT num_poste, code_departement, nom, lat, lon, alti, vent_complet, pluie_complete, jours_temp_ok
FROM station_inventory
WHERE statut = 'retenue'

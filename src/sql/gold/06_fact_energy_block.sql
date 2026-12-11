-- fact_energy_block : région × jour × bloc. is_incomplete = bloc du changement d'heure.
SELECT code_region, date, bloc, conso_sum, conso_min, conso_max, n, n_attendu, is_incomplete,
       conso_moy_mw, energie_mwh
FROM energy_block_clean

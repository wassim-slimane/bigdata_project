-- dim_region : 12 régions métropolitaines hors Corse, population municipale (Insee 2023).
SELECT code_region, first(nom_region) AS nom_region, sum(population_municipale) AS population
FROM departement_population
GROUP BY code_region

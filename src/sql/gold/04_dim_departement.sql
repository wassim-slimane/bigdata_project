-- dim_departement : rattachement à la région (flocon) et population municipale.
SELECT code_departement, nom_departement, code_region, population_municipale AS population
FROM departement_population

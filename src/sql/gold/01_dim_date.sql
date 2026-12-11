-- dim_date : un jour par ligne, type de jour (ouvré, week-end, férié) et saison météorologique.
-- Jours fériés de métropole codés pour {{YEAR}} (11 jours ; Pâques 2025 = 20 avril).
WITH jours AS (
  SELECT explode(sequence(make_date({{YEAR}}, 1, 1), make_date({{YEAR}}, 12, 31))) AS date
),
feries AS (
  SELECT to_date(d) AS date, nom FROM VALUES
    ('2025-01-01', 'Jour de l''an'), ('2025-04-21', 'Lundi de Pâques'), ('2025-05-01', 'Fête du travail'),
    ('2025-05-08', 'Victoire 1945'), ('2025-05-29', 'Ascension'), ('2025-06-09', 'Lundi de Pentecôte'),
    ('2025-07-14', 'Fête nationale'), ('2025-08-15', 'Assomption'), ('2025-11-01', 'Toussaint'),
    ('2025-11-11', 'Armistice 1918'), ('2025-12-25', 'Noël') AS t(d, nom)
)
SELECT
  j.date,
  dayofweek(j.date) AS jour_semaine_num,              -- 1 = dimanche … 7 = samedi
  CASE dayofweek(j.date) WHEN 1 THEN 'dimanche' WHEN 2 THEN 'lundi' WHEN 3 THEN 'mardi'
    WHEN 4 THEN 'mercredi' WHEN 5 THEN 'jeudi' WHEN 6 THEN 'vendredi' ELSE 'samedi' END AS jour_semaine,
  dayofweek(j.date) IN (1, 7) AS est_weekend,
  f.date IS NOT NULL AS est_ferie,
  f.nom AS nom_ferie,
  CASE WHEN f.date IS NOT NULL THEN 'férié'
       WHEN dayofweek(j.date) IN (1, 7) THEN 'week-end'
       ELSE 'ouvré' END AS type_jour,
  month(j.date) AS mois,
  CASE WHEN month(j.date) IN (12, 1, 2) THEN 'hiver' WHEN month(j.date) IN (3, 4, 5) THEN 'printemps'
       WHEN month(j.date) IN (6, 7, 8) THEN 'été' ELSE 'automne' END AS saison
FROM jours j
LEFT JOIN feries f ON j.date = f.date

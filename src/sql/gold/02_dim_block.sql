-- dim_block : les 4 blocs de 6 h de la journée (heure de Paris).
SELECT bloc, heure_debut, libelle FROM VALUES
  (0, 0, '00h-06h'), (1, 6, '06h-12h'), (2, 12, '12h-18h'), (3, 18, '18h-24h') AS t(bloc, heure_debut, libelle)

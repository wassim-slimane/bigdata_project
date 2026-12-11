"""Extraction des données météo quotidiennes 2025 : une station par département.

Lit les fichiers départementaux Météo-France (``Q_<dep>_latest-2025-2026_RR-T-Vent.csv.gz``,
Latin-1, séparateur « ; ») et écrit deux fichiers bronze, en Latin-1 comme la source :

- ``meteo_<année>_94stations.csv`` : relevés quotidiens des stations retenues,
  colonnes NUM_POSTE, AAAAMMJJ, RR, TN, TX, TM, FFM ;
- ``stations_inventaire_<année>.csv`` : une ligne par station active dans l'année
  (toutes, retenues ou non), avec altitude et nombre de jours complets. Le pipeline
  Spark réapplique les règles de sélection sur cet inventaire et journalise les
  exclusions.

Règles de sélection (appliquées dans cet ordre) :

1. station active : au moins un relevé dans l'année ;
2. température : TN, TX et TM renseignées au moins un jour ;
3. altitude : ALTI <= 1000 m ;
4. complétude : TN, TX et TM renseignées au moins 95 % des jours de l'année ;
5. une station par département : vent complet d'abord, puis pluie complète, puis
   altitude la plus basse, puis NUM_POSTE (départage déterministe).
   « Complet » = renseigné au moins 95 % des jours.

Aucune dépendance hors bibliothèque standard.
"""

from __future__ import annotations

import argparse
import calendar
import csv
import gzip
import io
import re
import sys
from dataclasses import dataclass
from pathlib import Path

ENCODING = "latin-1"
SEP = ";"
MAX_ALTITUDE_M = 1000.0
COMPLETENESS = 0.95
DATA_COLUMNS = ["NUM_POSTE", "AAAAMMJJ", "RR", "TN", "TX", "TM", "FFM"]
INVENTORY_COLUMNS = [
    "NUM_POSTE", "DEP", "NOM_USUEL", "LAT", "LON", "ALTI",
    "JOURS", "JOURS_TEMP_OK", "JOURS_VENT_OK", "JOURS_PLUIE_OK", "JOURS_TEMP_DOUTEUX",
]
FILE_PATTERN = re.compile(r"^Q_(\d{2})_latest-\d{4}-\d{4}_RR-T-Vent\.csv\.gz$")


@dataclass
class Station:
    """Statistiques d'une station sur l'année étudiée."""

    num_poste: str
    dep: str
    nom: str
    lat: str
    lon: str
    alti: float
    jours: int = 0
    jours_temp_ok: int = 0
    jours_vent_ok: int = 0
    jours_pluie_ok: int = 0
    jours_temp_douteux: int = 0

    def inventory_row(self) -> list[str]:
        """Ligne de l'inventaire, dans l'ordre de INVENTORY_COLUMNS."""
        return [
            self.num_poste, self.dep, self.nom, self.lat, self.lon, f"{self.alti:g}",
            str(self.jours), str(self.jours_temp_ok), str(self.jours_vent_ok),
            str(self.jours_pluie_ok), str(self.jours_temp_douteux),
        ]


def read_department(path: Path, dep: str, year: str) -> tuple[dict[str, Station], list[list[str]]]:
    """Lit un fichier départemental et renvoie les stations actives et leurs relevés de l'année.

    Args:
        path: fichier ``.csv.gz`` Météo-France.
        dep: code du département (deux chiffres).
        year: année retenue, ex. ``"2025"``.

    Returns:
        Les stations indexées par NUM_POSTE, et les relevés (colonnes DATA_COLUMNS).

    Raises:
        ValueError: si une colonne attendue manque.
    """
    stations: dict[str, Station] = {}
    rows: list[list[str]] = []
    with gzip.open(path, "rt", encoding=ENCODING, newline="") as fh:
        reader = csv.DictReader(fh, delimiter=SEP)
        required = set(DATA_COLUMNS) | {"NOM_USUEL", "LAT", "LON", "ALTI", "QTN", "QTX", "QTM"}
        missing = required - set(reader.fieldnames or [])
        if missing:
            raise ValueError(f"{path.name} : colonnes absentes {sorted(missing)}")
        for rec in reader:
            if not rec["AAAAMMJJ"].startswith(year):
                continue
            num = rec["NUM_POSTE"]
            st = stations.get(num)
            if st is None:
                st = Station(num, dep, rec["NOM_USUEL"], rec["LAT"], rec["LON"], float(rec["ALTI"]))
                stations[num] = st
            st.jours += 1
            if rec["TN"] and rec["TX"] and rec["TM"]:
                st.jours_temp_ok += 1
                if "2" in (rec["QTN"], rec["QTX"], rec["QTM"]):
                    st.jours_temp_douteux += 1
            if rec["FFM"]:
                st.jours_vent_ok += 1
            if rec["RR"]:
                st.jours_pluie_ok += 1
            rows.append([rec[c] for c in DATA_COLUMNS])
    return stations, rows


def select_stations(stations: list[Station], days_in_year: int) -> tuple[dict[str, Station], dict[str, int]]:
    """Applique les règles de sélection et renvoie la station retenue par département.

    Args:
        stations: toutes les stations actives dans l'année.
        days_in_year: nombre de jours de l'année (365 ou 366).

    Returns:
        La station retenue par code département, et les comptages de chaque étape.
    """
    min_days = COMPLETENESS * days_in_year
    with_temp = [s for s in stations if s.jours_temp_ok > 0]
    low = [s for s in with_temp if s.alti <= MAX_ALTITUDE_M]
    complete = [s for s in low if s.jours_temp_ok >= min_days]

    chosen: dict[str, Station] = {}
    for s in sorted(complete, key=lambda s: (
        s.dep,
        s.jours_vent_ok < min_days,   # False (vent complet) passe en premier
        s.jours_pluie_ok < min_days,
        s.alti,
        s.num_poste,
    )):
        chosen.setdefault(s.dep, s)

    counts = {
        "actives": len(stations),
        "avec_temperature": len(with_temp),
        "exclues_altitude": len(with_temp) - len(low),
        "exclues_completude": len(low) - len(complete),
        "eligibles": len(complete),
        "retenues": len(chosen),
        "retenues_sans_vent_complet": sum(s.jours_vent_ok < min_days for s in chosen.values()),
        "retenues_avec_temp_douteuse": sum(s.jours_temp_douteux > 0 for s in chosen.values()),
    }
    return chosen, counts


def write_csv(path: Path, header: list[str], rows: list[list[str]]) -> None:
    """Écrit un CSV « ; » en Latin-1, fins de ligne Unix."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding=ENCODING, newline="") as fh:
        writer = csv.writer(fh, delimiter=SEP, lineterminator="\n")
        writer.writerow(header)
        writer.writerows(rows)


def main(argv: list[str] | None = None) -> int:
    """Point d'entrée : lit les fichiers départementaux, sélectionne, écrit le bronze."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--raw-dir", type=Path, required=True, help="fichiers Q_<dep>_*.csv.gz")
    parser.add_argument("--out-dir", type=Path, required=True, help="dossier bronze météo")
    parser.add_argument("--year", default="2025")
    args = parser.parse_args(argv)

    files = sorted(p for p in args.raw_dir.iterdir() if FILE_PATTERN.match(p.name))
    if len(files) != 94:
        print(f"ERREUR : {len(files)} fichiers départementaux trouvés, 94 attendus", file=sys.stderr)
        return 1

    all_stations: dict[str, Station] = {}
    all_rows: list[list[str]] = []
    for path in files:
        dep = FILE_PATTERN.match(path.name).group(1)  # type: ignore[union-attr]
        stations, rows = read_department(path, dep, args.year)
        all_stations.update(stations)
        all_rows.extend(rows)

    days = 366 if calendar.isleap(int(args.year)) else 365
    chosen, counts = select_stations(list(all_stations.values()), days)
    if counts["retenues"] != 94:
        print(f"ERREUR : {counts['retenues']} départements couverts, 94 attendus", file=sys.stderr)
        return 1

    kept = {s.num_poste for s in chosen.values()}
    data_rows = sorted((r for r in all_rows if r[0] in kept), key=lambda r: (r[0], r[1]))
    inventory = [s.inventory_row() for s in sorted(all_stations.values(), key=lambda s: s.num_poste)]

    data_path = args.out_dir / f"meteo_{args.year}_94stations.csv"
    inv_path = args.out_dir / f"stations_inventaire_{args.year}.csv"
    write_csv(data_path, DATA_COLUMNS, data_rows)
    write_csv(inv_path, INVENTORY_COLUMNS, inventory)

    print(f"Sélection des stations {args.year} ({days} jours, complétude >= {COMPLETENESS:.0%}) :")
    for key, value in counts.items():
        print(f"  {key:<30} {value}")
    print(f"  relevés écrits                 {len(data_rows)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

"""Silver → gold : modèle en constellation et indicateurs, en Spark SQL.

Expose les tables silver (Parquet) comme vues, puis exécute dans l'ordre les fichiers
``src/sql/gold/NN_<table>.sql`` : chaque fichier est une requête ``SELECT`` dont le résultat
devient la vue ``<table>`` (utilisable par les fichiers suivants) et est écrit en Parquet dans
``<gold>/<table>``.

Paramètres substitués dans le SQL : ``{{YEAR}}`` (année) et ``{{TM_MAX}}`` (seuil de TM
régionale, en °C, du régime de chauffage pour la thermosensibilité ; variable ``TM_MAX``,
15 par défaut).

Usage (mise au point locale, mémoire limitée) ::

    set -a; source .env; set +a
    src/spark/run_local.sh src/spark/silver_to_gold.py
    src/spark/run_local.sh src/spark/silver_to_gold.py --silver data/silver --gold data/gold
"""

from __future__ import annotations

import argparse
import logging
import os
import re
import sys
from pathlib import Path

from pyspark.sql import SparkSession

from bronze_to_silver import PipelineError, build_spark, to_uri

SQL_DIR = Path(__file__).resolve().parents[1] / "sql" / "gold"
SQL_FILE_RE = re.compile(r"^\d{2}_([a-z0-9_]+)\.sql$")
SILVER_TABLES = ("energy_block_clean", "station_inventory", "weather_station_day_clean",
                 "departement_population", "rejects")
# Les jours fériés de 01_dim_date.sql sont codés pour cette seule année.
SUPPORTED_YEARS = (2025,)

log = logging.getLogger("silver_to_gold")


def quality(source: str, label: str, value: object) -> None:
    """Journalise un comptage dans le même format que bronze_to_silver (lignes ``QUALITE |``)."""
    log.info("QUALITE | %-11s | %-45s | %s", source, label, value)


def resolve_paths(silver: str | None, gold: str | None) -> tuple[str, str]:
    """Racines silver et gold, depuis les options ou ``BUCKET`` / ``SILVER_PREFIX`` / ``GOLD_PREFIX``.

    Raises:
        PipelineError: si un chemin manque et que ``BUCKET`` n'est pas défini.
    """
    bucket = os.environ.get("BUCKET", "").strip()
    if (silver is None or gold is None) and not bucket:
        raise PipelineError("BUCKET absent : définir BUCKET (voir .env.example) ou --silver/--gold")
    silver_uri = to_uri(silver) if silver else f"s3a://{bucket}/{os.environ.get('SILVER_PREFIX', 'silver')}"
    gold_uri = to_uri(gold) if gold else f"s3a://{bucket}/{os.environ.get('GOLD_PREFIX', 'gold')}"
    return silver_uri.rstrip("/"), gold_uri.rstrip("/")


def sql_files() -> list[tuple[str, Path]]:
    """Fichiers SQL du gold triés, avec le nom de table déduit du nom de fichier.

    Raises:
        PipelineError: si aucun fichier n'est trouvé.
    """
    files = []
    for path in sorted(SQL_DIR.glob("*.sql")):
        match = SQL_FILE_RE.match(path.name)
        if match:
            files.append((match.group(1), path))
    if not files:
        raise PipelineError(f"aucun fichier SQL dans {SQL_DIR}")
    return files


def render(sql: str, params: dict[str, str]) -> str:
    """Remplace les paramètres ``{{NOM}}`` ; échoue si un paramètre reste non défini.

    Raises:
        PipelineError: si un ``{{...}}`` n'a pas de valeur.
    """
    for name, value in params.items():
        sql = sql.replace("{{" + name + "}}", value)
    leftover = re.findall(r"\{\{(\w+)\}\}", sql)
    if leftover:
        raise PipelineError(f"paramètres SQL non définis : {sorted(set(leftover))}")
    return sql


def log_headline(spark: SparkSession) -> None:
    """Journalise les résultats principaux : thermosensibilité et consommation par habitant."""
    rows = spark.sql("""
        SELECT t.nom_region, t.n_obs, t.thermosensibilite_mw_par_c AS mw_c,
               t.thermosensibilite_mw_par_c_par_million_hab AS mw_c_mhab, t.r2, c.mwh_par_hab
        FROM kpi_thermosensitivity t JOIN kpi_conso_per_capita c USING (code_region)
        WHERE t.type_jour = 'tous' AND t.bloc = 'tous'
        ORDER BY mw_c_mhab DESC""").collect()
    log.info("RESULTAT | %-28s | %6s | %8s | %12s | %5s | %8s",
             "région", "n_obs", "MW/°C", "MW/°C/M hab", "R²", "MWh/hab")
    for r in rows:
        log.info("RESULTAT | %-28s | %6d | %8.1f | %12.1f | %5.2f | %8.2f",
                 r["nom_region"], r["n_obs"], r["mw_c"], r["mw_c_mhab"], r["r2"], r["mwh_par_hab"])


def run(spark: SparkSession, silver: str, gold: str, year: int, tm_max: float) -> None:
    """Expose le silver, exécute les fichiers SQL dans l'ordre et écrit chaque table gold."""
    if year not in SUPPORTED_YEARS:
        raise PipelineError(f"année {year} non prise en charge (jours fériés codés pour {SUPPORTED_YEARS})")
    log.info("Silver : %s", silver)
    log.info("Gold   : %s", gold)
    log.info("Paramètres : YEAR=%s, TM_MAX=%s °C", year, tm_max)

    for table in SILVER_TABLES:
        spark.read.parquet(f"{silver}/{table}").createOrReplaceTempView(table)

    params = {"YEAR": str(year), "TM_MAX": repr(float(tm_max))}
    for table, path in sql_files():
        df = spark.sql(render(path.read_text(encoding="utf-8"), params)).cache()
        df.createOrReplaceTempView(table)
        df.coalesce(1).write.mode("overwrite").parquet(f"{gold}/{table}")
        quality("gold", f"{table} (lignes écrites)", df.count())

    log_headline(spark)


def main(argv: list[str] | None = None) -> int:
    """Point d'entrée : options, session Spark, exécution ; code 1 en cas d'erreur."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--silver", help="racine silver (défaut : s3a://$BUCKET/$SILVER_PREFIX)")
    parser.add_argument("--gold", help="racine gold (défaut : s3a://$BUCKET/$GOLD_PREFIX)")
    parser.add_argument("--year", type=int, default=2025)
    parser.add_argument("--tm-max", type=float, default=float(os.environ.get("TM_MAX", "15")),
                        help="seuil de TM régionale (°C) pour la thermosensibilité, défaut 15")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s : %(message)s",
                        stream=sys.stdout)
    try:
        silver, gold = resolve_paths(args.silver, args.gold)
    except PipelineError as exc:
        log.error("%s", exc)
        return 1

    spark = build_spark("silver_to_gold")
    spark.sparkContext.setLogLevel("WARN")
    try:
        run(spark, silver, gold, args.year, args.tm_max)
    except PipelineError as exc:
        log.error("Arrêt : %s", exc)
        return 1
    finally:
        spark.stop()
    log.info("Silver → gold terminé")
    return 0


if __name__ == "__main__":
    sys.exit(main())

"""Bronze → silver : typage, contrôles de qualité et sélection des stations (PySpark).

Lit les fichiers bruts de ``<bronze>/`` (produits par ``src/ingest/``) et écrit en Parquet
dans ``<silver>/`` :

- ``energy_block_clean``        région × jour × bloc de 6 h (heure de Paris), avec ``n_attendu``
                                (10, 12 ou 14 demi-heures selon le changement d'heure) et
                                ``is_incomplete`` ;
- ``station_inventory``         toutes les stations actives de l'année, avec leur statut de
                                sélection (règles réappliquées ici, voir ``select_stations``) ;
- ``weather_station_day_clean`` station retenue × jour, valeurs typées et indicateurs qualité ;
- ``departement_population``    département → région, population (Insee, métropole hors Corse) ;
- ``rejects``                   une ligne par anomalie : ``exclue`` (ligne retirée) ou
                                ``signalée`` (ligne conservée avec un indicateur).

Les comptages de qualité sont écrits dans les logs (lignes ``QUALITE |``) : ils servent de
preuve d'exécution.

Chemins : par défaut ``s3a://$BUCKET/$BRONZE_PREFIX`` et ``s3a://$BUCKET/$SILVER_PREFIX``
(voir ``.env.example``) ; ``--bronze`` et ``--silver`` les remplacent (chemin local ou URI).

Usage (mise au point locale, sans executors Kubernetes) ::

    set -a; source .env; set +a
    spark-submit --master "local[2]" --driver-memory 1g src/spark/bronze_to_silver.py
    # fichiers locaux, sans S3 :
    spark-submit --master "local[2]" --driver-memory 1g src/spark/bronze_to_silver.py \\
        --bronze data/bronze --silver data/silver
"""

from __future__ import annotations

import argparse
import calendar
import logging
import os
import sys
from dataclasses import dataclass
from functools import reduce
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

# Périmètre : 12 régions métropolitaines hors Corse (code Insee 94).
REGIONS_METRO = ("11", "24", "27", "28", "32", "44", "52", "53", "75", "76", "84", "93")
TIMEZONE = "Europe/Paris"
BLOCK_HOURS = 6
HALF_HOURS_PER_HOUR = 2

# Règles de sélection des stations (identiques à src/ingest/extract_meteo.py).
MAX_ALTITUDE_M = 1000.0
COMPLETENESS = 0.95

# Bornes de plausibilité ; une valeur hors bornes est mise à null et signalée.
BOUNDS = {"tn": (-40.0, 50.0), "tx": (-40.0, 50.0), "tm": (-40.0, 50.0),
          "rr": (0.0, 500.0), "ffm": (0.0, 60.0)}

ECO2MIX_FILE = "eco2mix/eco2mix_regions_2025_bloc6h.csv"
METEO_FILE = "meteo/meteo_{year}_94stations.csv"
INVENTORY_FILE = "meteo/stations_inventaire_{year}.csv"
INSEE_FILE = "referentiel/insee_popref2023_departements.csv"

# Début de bloc, ex. « [2025-03-30T00:00:00+01:00, 2025-03-30T06:00:00+01:00[ ».
# La borne de fin écrite par l'API garde le décalage horaire du début : elle est fausse les
# jours de changement d'heure, d'où le recalcul de la fin à partir de l'heure locale.
BLOC_START_RE = r"^\[(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})[+-]\d{2}:\d{2}, "

REJECT_COLUMNS = ["source", "cle", "regle", "action", "detail"]

log = logging.getLogger("bronze_to_silver")


class PipelineError(RuntimeError):
    """Erreur de structure des données : le pipeline s'arrête plutôt que d'écrire un silver faux."""


@dataclass(frozen=True)
class Paths:
    """Racines bronze et silver (URI s3a:// ou file://)."""

    bronze: str
    silver: str


# --------------------------------------------------------------------------- utilitaires


def quality(source: str, label: str, value: object) -> None:
    """Journalise un comptage de qualité dans un format stable, repérable dans les logs."""
    log.info("QUALITE | %-11s | %-45s | %s", source, label, value)


def to_uri(path: str) -> str:
    """Convertit un chemin local en URI ``file://`` absolue ; laisse les URI telles quelles."""
    if "://" in path:
        return path.rstrip("/")
    return Path(path).resolve().as_uri()


def resolve_paths(bronze: str | None, silver: str | None) -> Paths:
    """Détermine les chemins bronze et silver à partir des options ou des variables d'environnement.

    Raises:
        PipelineError: si un chemin manque et que ``BUCKET`` n'est pas défini.
    """
    bucket = os.environ.get("BUCKET", "").strip()
    if (bronze is None or silver is None) and not bucket:
        raise PipelineError("BUCKET absent : définir BUCKET (voir .env.example) ou --bronze/--silver")
    bronze_uri = to_uri(bronze) if bronze else f"s3a://{bucket}/{os.environ.get('BRONZE_PREFIX', 'bronze')}"
    silver_uri = to_uri(silver) if silver else f"s3a://{bucket}/{os.environ.get('SILVER_PREFIX', 'silver')}"
    return Paths(bronze=bronze_uri.rstrip("/"), silver=silver_uri.rstrip("/"))


def build_spark(app_name: str) -> SparkSession:
    """Crée la session Spark ; configure S3A depuis ``AWS_S3_ENDPOINT`` si la variable existe.

    Les identifiants sont lus dans les variables d'environnement ``AWS_*`` par le fournisseur
    du SDK AWS : ils n'apparaissent jamais dans la configuration Spark ni dans les logs.
    """
    builder = (SparkSession.builder.appName(app_name)
               # Horodatages « naïfs » en UTC ; l'heure de Paris est gérée explicitement.
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "8"))
    endpoint = os.environ.get("AWS_S3_ENDPOINT", "").strip()
    if endpoint:
        if not endpoint.startswith("http"):
            endpoint = f"https://{endpoint}"
        builder = (builder
                   .config("spark.hadoop.fs.s3a.endpoint", endpoint)
                   .config("spark.hadoop.fs.s3a.endpoint.region", os.environ.get("AWS_DEFAULT_REGION", "us-east-1"))
                   .config("spark.hadoop.fs.s3a.path.style.access", "true")
                   .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                           "software.amazon.awssdk.auth.credentials.EnvironmentVariableCredentialsProvider"))
    return builder.getOrCreate()


def read_csv(spark: SparkSession, path: str, encoding: str, required: list[str]) -> DataFrame:
    """Lit un CSV « ; » en chaînes de caractères (typage explicite ensuite).

    Retire un éventuel BOM UTF-8 du nom de la première colonne (cas du fichier éCO2mix).

    Raises:
        PipelineError: si une colonne attendue manque.
    """
    df = (spark.read.option("header", True).option("sep", ";").option("encoding", encoding)
          .option("inferSchema", False).option("mode", "FAILFAST").csv(path))
    df = df.toDF(*[c.lstrip("\ufeff").strip() for c in df.columns])
    missing = sorted(set(required) - set(df.columns))
    if missing:
        raise PipelineError(f"{path} : colonnes absentes {missing}")
    return df


def first_failing_rule(rules: list[tuple[str, Column]]) -> Column:
    """Renvoie le nom de la première règle violée (condition vraie), sinon null."""
    expr = F.lit(None).cast("string")
    for name, failed in reversed(rules):
        expr = F.when(failed, F.lit(name)).otherwise(expr)
    return expr


def reject_rows(df: DataFrame, source: str, key: Column, rule: Column, action: str, detail: Column) -> DataFrame:
    """Met des lignes au format de la table ``rejects``."""
    return df.select(F.lit(source).alias("source"), key.cast("string").alias("cle"),
                     rule.cast("string").alias("regle"), F.lit(action).alias("action"),
                     detail.cast("string").alias("detail"))


def log_rejects_by_rule(rejects: DataFrame, source: str) -> None:
    """Journalise le nombre d'anomalies par règle pour une source."""
    rows = (rejects.where(F.col("source") == source).groupBy("regle", "action").count()
            .orderBy("regle").collect())
    if not rows:
        quality(source, "anomalies", 0)
    for r in rows:
        quality(source, f"{r['regle']} ({r['action']})", r["count"])


# --------------------------------------------------------------------------- énergie


def clean_energy(raw: DataFrame, year: int) -> tuple[DataFrame, DataFrame]:
    """Type et contrôle les blocs éCO2mix.

    Le nombre de demi-heures attendu est calculé sur la durée réelle du bloc : début et fin
    en heure de Paris convertis en UTC (5 h le 30/03, 7 h le 26/10 pour le bloc 00 h–06 h).

    Returns:
        Les blocs retenus (``is_incomplete`` signale ``n != n_attendu``) et les anomalies.
    """
    start_local = F.to_timestamp(F.regexp_extract("bloc", BLOC_START_RE, 1), "yyyy-MM-dd'T'HH:mm:ss")
    df = raw.select(
        F.trim("code_insee_region").alias("code_region"),
        F.col("bloc").alias("bloc_brut"),
        start_local.alias("debut_local"),
        F.col("conso_sum").cast("long").alias("conso_sum"),
        F.col("conso_min").cast("int").alias("conso_min"),
        F.col("conso_max").cast("int").alias("conso_max"),
        F.col("n").cast("int").alias("n"),
    )
    df = (df
          .withColumn("date", F.to_date("debut_local"))
          .withColumn("heure_debut", F.hour("debut_local"))
          .withColumn("debut_utc", F.to_utc_timestamp("debut_local", TIMEZONE))
          .withColumn("fin_utc", F.to_utc_timestamp(
              F.col("debut_local") + F.expr(f"INTERVAL {BLOCK_HOURS} HOURS"), TIMEZONE))
          .withColumn("n_attendu", ((F.unix_timestamp("fin_utc") - F.unix_timestamp("debut_utc"))
                                    / 3600 * HALF_HOURS_PER_HOUR).cast("int")))

    dup_rank = F.row_number().over(Window.partitionBy("code_region", "bloc_brut").orderBy("conso_sum"))
    moy = F.col("conso_sum") / F.col("n")
    df = df.withColumn("motif", first_failing_rule([
        ("bloc_illisible", F.col("debut_local").isNull()
         | ~F.col("heure_debut").isin(0, 6, 12, 18)),
        ("hors_periode", F.year("date") != year),
        ("region_hors_perimetre", ~F.col("code_region").isin(*REGIONS_METRO)),
        ("valeur_manquante", F.col("conso_sum").isNull() | F.col("conso_min").isNull()
         | F.col("conso_max").isNull() | F.col("n").isNull()),
        ("n_non_positif", F.col("n") <= 0),
        ("conso_non_positive", F.col("conso_min") <= 0),
        ("incoherence_min_moy_max", (moy < F.col("conso_min")) | (moy > F.col("conso_max"))),
        ("doublon", dup_rank > 1),
    ])).cache()

    key = F.concat_ws("|", "code_region", "bloc_brut")
    excluded = reject_rows(df.where(F.col("motif").isNotNull()), "eco2mix", key, F.col("motif"),
                           "exclue", F.lit(None))
    kept = df.where(F.col("motif").isNull()).withColumn("is_incomplete", F.col("n") != F.col("n_attendu"))
    flagged = reject_rows(
        kept.where("is_incomplete"), "eco2mix", key, F.lit("bloc_incomplet_changement_heure"), "signalée",
        F.concat(F.lit("n="), F.col("n"), F.lit(", attendu="), F.col("n_attendu")))

    clean = kept.select(
        "code_region", "date", "heure_debut",
        (F.col("heure_debut") / BLOCK_HOURS).cast("int").alias("bloc"),
        "debut_utc", "fin_utc", "conso_sum", "conso_min", "conso_max", "n", "n_attendu", "is_incomplete",
        (F.col("conso_sum") / F.col("n")).alias("conso_moy_mw"),
        (F.col("conso_sum") / HALF_HOURS_PER_HOUR).alias("energie_mwh"),
    )
    return clean, excluded.unionByName(flagged)


# --------------------------------------------------------------------------- stations


def select_stations(raw_inventory: DataFrame, days_in_year: int) -> DataFrame:
    """Réapplique les règles de sélection sur l'inventaire et donne un statut à chaque station.

    Statuts : ``exclue_sans_temperature``, ``exclue_altitude``, ``exclue_completude``,
    ``non_retenue`` (éligible, mais une autre station du département passe avant) et ``retenue``.
    Ordre de choix : vent complet, pluie complète, altitude la plus basse, ``NUM_POSTE``.
    """
    min_days = COMPLETENESS * days_in_year
    inv = raw_inventory.select(
        F.col("NUM_POSTE").alias("num_poste"), F.col("DEP").alias("code_departement"),
        F.col("NOM_USUEL").alias("nom"), F.col("LAT").cast("double").alias("lat"),
        F.col("LON").cast("double").alias("lon"), F.col("ALTI").cast("double").alias("alti"),
        F.col("JOURS").cast("int").alias("jours"),
        F.col("JOURS_TEMP_OK").cast("int").alias("jours_temp_ok"),
        F.col("JOURS_VENT_OK").cast("int").alias("jours_vent_ok"),
        F.col("JOURS_PLUIE_OK").cast("int").alias("jours_pluie_ok"),
        F.col("JOURS_TEMP_DOUTEUX").cast("int").alias("jours_temp_douteux"),
    )
    inv = (inv
           .withColumn("vent_complet", F.col("jours_vent_ok") >= min_days)
           .withColumn("pluie_complete", F.col("jours_pluie_ok") >= min_days)
           .withColumn("statut", first_failing_rule([
               ("exclue_sans_temperature", F.col("jours_temp_ok") <= 0),
               ("exclue_altitude", F.col("alti") > MAX_ALTITUDE_M),
               ("exclue_completude", F.col("jours_temp_ok") < min_days),
           ])))
    rank = F.row_number().over(Window.partitionBy("code_departement").orderBy(
        F.col("vent_complet").desc(), F.col("pluie_complete").desc(), "alti", "num_poste"))
    eligible = (inv.where(F.col("statut").isNull())
                .withColumn("statut", F.when(rank == 1, "retenue").otherwise("non_retenue")))
    return inv.where(F.col("statut").isNotNull()).unionByName(eligible)


def log_station_selection(stations: DataFrame) -> None:
    """Journalise l'entonnoir de sélection (mêmes étapes que le plan et extract_meteo.py)."""
    counts = {r["statut"]: r["count"] for r in stations.groupBy("statut").count().collect()}
    total = sum(counts.values())
    with_temp = total - counts.get("exclue_sans_temperature", 0)
    quality("stations", "actives dans l'année", total)
    quality("stations", "avec température", with_temp)
    quality("stations", "exclues altitude > 1000 m", counts.get("exclue_altitude", 0))
    quality("stations", "exclues complétude < 95 %", counts.get("exclue_completude", 0))
    quality("stations", "éligibles", counts.get("retenue", 0) + counts.get("non_retenue", 0))
    quality("stations", "retenues (1 par département)", counts.get("retenue", 0))
    retained = stations.where(F.col("statut") == "retenue")
    quality("stations", "retenues sans vent complet", retained.where(~F.col("vent_complet")).count())
    quality("stations", "retenues avec température douteuse",
            retained.where(F.col("jours_temp_douteux") > 0).count())
    quality("stations", "altitude max. des retenues (m)",
            retained.agg(F.max("alti")).first()[0])


# --------------------------------------------------------------------------- météo


def clean_weather(raw: DataFrame, retained: DataFrame, year: int) -> tuple[DataFrame, DataFrame]:
    """Type et contrôle les relevés quotidiens des stations retenues.

    Raises:
        PipelineError: si les stations du fichier ne sont pas exactement les stations retenues.
    """
    file_stations = {r[0] for r in raw.select("NUM_POSTE").distinct().collect()}
    retained_ids = {r[0] for r in retained.select("num_poste").collect()}
    if file_stations != retained_ids:
        raise PipelineError(
            f"stations du fichier météo ≠ stations retenues sur l'inventaire : "
            f"{len(file_stations - retained_ids)} en trop, {len(retained_ids - file_stations)} manquantes")

    df = raw.select(
        F.col("NUM_POSTE").alias("num_poste"),
        F.to_date("AAAAMMJJ", "yyyyMMdd").alias("date"),
        *[F.col(c.upper()).cast("double").alias(c) for c in ("rr", "tn", "tx", "tm", "ffm")],
    ).join(retained.select("num_poste", "code_departement"), "num_poste")

    key = F.concat_ws("|", "num_poste", F.date_format("date", "yyyy-MM-dd"))
    dup_rank = F.row_number().over(Window.partitionBy("num_poste", "date").orderBy("tm"))
    df = df.withColumn("motif", first_failing_rule([
        ("date_illisible", F.col("date").isNull()),
        ("hors_periode", F.year("date") != year),
        ("doublon", dup_rank > 1),
    ])).cache()
    rejects = [reject_rows(df.where(F.col("motif").isNotNull()), "meteo", key, F.col("motif"),
                           "exclue", F.lit(None))]
    df = df.where(F.col("motif").isNull()).drop("motif")

    # Valeurs hors bornes : mises à null, ligne conservée.
    for col, (low, high) in BOUNDS.items():
        out = F.col(col).isNotNull() & ((F.col(col) < low) | (F.col(col) > high))
        rejects.append(reject_rows(df.where(out), "meteo", key, F.lit(f"hors_bornes_{col}"), "signalée",
                                   F.col(col)))
        df = df.withColumn(col, F.when(out, F.lit(None).cast("double")).otherwise(F.col(col)))

    df = (df
          .withColumn("temp_complete", F.col("tn").isNotNull() & F.col("tx").isNotNull() & F.col("tm").isNotNull())
          .withColumn("tm_hors_tn_tx", F.col("temp_complete")
                      & ((F.col("tm") < F.col("tn")) | (F.col("tm") > F.col("tx"))))
          .cache())
    rejects += [
        reject_rows(df.where(~F.col("temp_complete")), "meteo", key, F.lit("temperature_manquante"),
                    "signalée", F.concat_ws(" ", F.lit("TN/TX/TM ="), "tn", "tx", "tm")),
        reject_rows(df.where(F.col("rr").isNull()), "meteo", key, F.lit("pluie_manquante"), "signalée",
                    F.lit(None)),
        reject_rows(df.where("tm_hors_tn_tx"), "meteo", key, F.lit("tm_hors_tn_tx"), "signalée",
                    F.concat_ws(" ", F.lit("TN/TM/TX ="), "tn", "tm", "tx")),
    ]

    # Jours absents : grille station × jour de l'année, moins les jours présents.
    days = F.sequence(F.make_date(F.lit(year), F.lit(1), F.lit(1)), F.make_date(F.lit(year), F.lit(12), F.lit(31)))
    grid = retained.select("num_poste", F.explode(days).alias("date"))
    missing = grid.join(df.select("num_poste", "date"), ["num_poste", "date"], "left_anti")
    rejects.append(reject_rows(missing, "meteo", key, F.lit("jour_absent"), "signalée", F.lit(None)))

    quality("meteo", "jours sans vent (FFM vide, info)", df.where(F.col("ffm").isNull()).count())
    clean = df.select("num_poste", "code_departement", "date", "tn", "tx", "tm", "rr", "ffm",
                      "temp_complete", "tm_hors_tn_tx")
    return clean, reduce(DataFrame.unionByName, rejects)


# --------------------------------------------------------------------------- référentiel


def clean_departements(raw: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Garde les départements de métropole hors Corse, avec région et population (Insee)."""
    df = raw.select(
        F.trim("REG").alias("code_region"), F.trim("Région").alias("nom_region"),
        F.trim("DEP").alias("code_departement"), F.trim("Département").alias("nom_departement"),
        F.col("PMUN").cast("long").alias("population_municipale"),
        F.col("PTOT").cast("long").alias("population_totale"),
    )
    df = df.withColumn("motif", first_failing_rule([
        ("hors_perimetre", ~F.col("code_region").isin(*REGIONS_METRO)),
        ("population_manquante", F.col("population_municipale").isNull()
         | (F.col("population_municipale") <= 0)),
    ])).cache()
    rejects = reject_rows(df.where(F.col("motif").isNotNull()), "referentiel", F.col("code_departement"),
                          F.col("motif"), "exclue", F.col("nom_departement"))
    return df.where(F.col("motif").isNull()).drop("motif"), rejects


# --------------------------------------------------------------------------- orchestration


def check_structure(energy: DataFrame, departements: DataFrame, stations: DataFrame) -> None:
    """Contrôles bloquants de cohérence entre les sources.

    Raises:
        PipelineError: si le périmètre (12 régions, 94 départements, 1 station par département)
            n'est pas respecté.
    """
    regions = {r[0] for r in energy.select("code_region").distinct().collect()}
    if regions != set(REGIONS_METRO):
        raise PipelineError(f"régions éCO2mix : {sorted(regions)}, attendu {list(REGIONS_METRO)}")
    deps = {r[0] for r in departements.select("code_departement").collect()}
    dep_regions = {r[0] for r in departements.select("code_region").distinct().collect()}
    if len(deps) != 94 or dep_regions != set(REGIONS_METRO):
        raise PipelineError(f"référentiel : {len(deps)} départements, {len(dep_regions)} régions (94 / 12 attendus)")
    retained_deps = [r[0] for r in stations.where(F.col("statut") == "retenue").select("code_departement").collect()]
    if len(retained_deps) != len(set(retained_deps)) or set(retained_deps) != deps:
        raise PipelineError(f"stations retenues : {len(retained_deps)} pour {len(deps)} départements")


def write(df: DataFrame, paths: Paths, name: str) -> None:
    """Écrit une table silver en Parquet (écrasement), en un seul fichier vu la taille."""
    target = f"{paths.silver}/{name}"
    df.coalesce(1).write.mode("overwrite").parquet(target)
    quality("silver", f"{name} (lignes écrites)", df.count())


def run(spark: SparkSession, paths: Paths, year: int) -> None:
    """Enchaîne lecture bronze, nettoyage, contrôles et écriture silver."""
    days = 366 if calendar.isleap(year) else 365
    log.info("Bronze : %s", paths.bronze)
    log.info("Silver : %s", paths.silver)

    raw_energy = read_csv(spark, f"{paths.bronze}/{ECO2MIX_FILE}", "UTF-8",
                          ["code_insee_region", "bloc", "conso_sum", "conso_min", "conso_max", "n"])
    raw_meteo = read_csv(spark, f"{paths.bronze}/{METEO_FILE.format(year=year)}", "ISO-8859-1",
                         ["NUM_POSTE", "AAAAMMJJ", "RR", "TN", "TX", "TM", "FFM"])
    raw_inventory = read_csv(spark, f"{paths.bronze}/{INVENTORY_FILE.format(year=year)}", "ISO-8859-1",
                             ["NUM_POSTE", "DEP", "NOM_USUEL", "LAT", "LON", "ALTI", "JOURS", "JOURS_TEMP_OK",
                              "JOURS_VENT_OK", "JOURS_PLUIE_OK", "JOURS_TEMP_DOUTEUX"])
    raw_insee = read_csv(spark, f"{paths.bronze}/{INSEE_FILE}", "UTF-8",
                         ["REG", "Région", "DEP", "Département", "PMUN", "PTOT"])

    quality("eco2mix", "blocs lus", raw_energy.count())
    energy, energy_rejects = clean_energy(raw_energy, year)
    energy.cache()

    quality("referentiel", "départements lus", raw_insee.count())
    departements, dep_rejects = clean_departements(raw_insee)

    stations = select_stations(raw_inventory, days).cache()
    log_station_selection(stations)
    check_structure(energy, departements, stations)

    quality("meteo", "relevés lus", raw_meteo.count())
    weather, weather_rejects = clean_weather(raw_meteo, stations.where(F.col("statut") == "retenue"), year)

    rejects = (energy_rejects.unionByName(weather_rejects).unionByName(dep_rejects)
               .select(*REJECT_COLUMNS).cache())
    for source in ("eco2mix", "meteo", "referentiel"):
        log_rejects_by_rule(rejects, source)

    write(energy, paths, "energy_block_clean")
    write(stations, paths, "station_inventory")
    write(weather, paths, "weather_station_day_clean")
    write(departements, paths, "departement_population")
    write(rejects, paths, "rejects")


def main(argv: list[str] | None = None) -> int:
    """Point d'entrée : options, session Spark, exécution ; code 1 en cas d'erreur."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--bronze", help="racine bronze (défaut : s3a://$BUCKET/$BRONZE_PREFIX)")
    parser.add_argument("--silver", help="racine silver (défaut : s3a://$BUCKET/$SILVER_PREFIX)")
    parser.add_argument("--year", type=int, default=2025)
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s : %(message)s",
                        stream=sys.stdout)
    try:
        paths = resolve_paths(args.bronze, args.silver)
    except PipelineError as exc:
        log.error("%s", exc)
        return 1

    spark = build_spark("bronze_to_silver")
    spark.sparkContext.setLogLevel("WARN")
    try:
        run(spark, paths, args.year)
    except PipelineError as exc:
        log.error("Arrêt : %s", exc)
        return 1
    finally:
        spark.stop()
    log.info("Bronze → silver terminé")
    return 0


if __name__ == "__main__":
    sys.exit(main())

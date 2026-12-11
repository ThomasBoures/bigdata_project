"""Test "dataset 100 fois plus gros" : on copie 100 fois le csv bronze et on mesure le même calcul
(taux de retard > 15 min par année) avec Spark et avec DuckDB, sur 1 copie puis sur 100 copies.

Usage : python src/verification/test_x100.py (après source src/setup/onyxia_init.sh et download_bronze.sh)
Le csv est pris dans data/raw/ (copie locale faite par download_bronze.sh), les copies vont dans data/x100/.
"""

import glob
import os
import shutil
import sys
import time
from datetime import datetime
from zoneinfo import ZoneInfo

import duckdb
from pyspark.sql import functions as F

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "processing"))
from spark_session import BUCKET, get_spark  # noqa: E402

NB_COPIES = 100
csvs = sorted(glob.glob("data/raw/regularite-mensuelle-tgv-aqst/ingest_date=*/regularite-mensuelle-tgv-aqst.csv"))
if not csvs:
    raise SystemExit("csv absent : lancer d'abord bash src/ingestion/download_bronze.sh")
CSV = csvs[-1]

date = datetime.now(ZoneInfo("Europe/Paris")).strftime("%Y-%m-%d %H:%M:%S")
print(f"[{date}] namespace={BUCKET} csv={CSV}")

# on prépare les dossiers x1 et x100
shutil.rmtree("data/x1", ignore_errors=True)
shutil.rmtree("data/x100", ignore_errors=True)
os.makedirs("data/x1")
os.makedirs("data/x100")
shutil.copy(CSV, "data/x1/copie_000.csv")
for i in range(NB_COPIES):
    shutil.copy(CSV, f"data/x100/copie_{i:03d}.csv")
taille_x1 = os.path.getsize(CSV) / 1e6
print(f"x1 : {taille_x1:.1f} Mo - x100 : {taille_x1 * NB_COPIES:.0f} Mo ({NB_COPIES} fichiers)")


def calcul_duckdb(dossier):
    con = duckdb.connect()
    con.sql("SET threads = 2")  # même nombre de cœurs que Spark (local[2])
    t = time.time()
    res = con.sql(f"""
        SELECT CAST(substr(date, 1, 4) AS INTEGER) AS annee, count(*) AS lignes,
               round(100.0 * sum(nb_train_retard_sup_15) / sum(nb_train_prevu - nb_annulation), 2) AS taux
        FROM read_csv('{dossier}/*.csv', delim=';', header=true, quote='"', escape='"')
        WHERE nb_train_prevu > 0
        GROUP BY annee ORDER BY annee
    """).fetchall()
    return time.time() - t, res


def calcul_spark(spark, dossier):
    t = time.time()
    df = spark.read.csv("file://" + os.path.abspath(dossier), sep=";", header=True, multiLine=True, escape='"')
    df = df.select(
        F.substring("date", 1, 4).cast("int").alias("annee"),
        F.col("nb_train_prevu").cast("int").alias("prevu"),
        F.col("nb_annulation").cast("int").alias("annul"),
        F.col("nb_train_retard_sup_15").cast("int").alias("retards15"),
    ).where(F.col("prevu") > 0)
    res = df.groupBy("annee").agg(
        F.count("*").alias("lignes"),
        F.round(100 * F.sum("retards15") / F.sum(F.col("prevu") - F.col("annul")), 2).alias("taux"),
    ).orderBy("annee").collect()
    return time.time() - t, [tuple(r) for r in res]


spark = get_spark("test-x100", iceberg=False)
resultats = {}
for dossier in ["data/x1", "data/x100"]:
    duree_d, res_d = calcul_duckdb(dossier)
    duree_s, res_s = calcul_spark(spark, dossier)
    lignes = sum(r[1] for r in res_d)
    # même taux attendu à x1 et x100 (les copies sont identiques), seules les lignes sont multipliées
    pareil = [(r[0], r[2]) for r in res_d] == [(r[0], r[2]) for r in res_s]
    resultats[dossier] = (duree_d, duree_s)
    print(f"{dossier:10} lignes={lignes:>9}  DuckDB={duree_d:6.1f} s  Spark={duree_s:6.1f} s  "
          f"mêmes taux Spark/DuckDB : {pareil}")

spark.stop()
d1, s1 = resultats["data/x1"]
d100, s100 = resultats["data/x100"]
print(f"Facteur de temps x1 -> x100 : DuckDB x{d100 / d1:.1f}, Spark x{s100 / s1:.1f}")
shutil.rmtree("data/x100", ignore_errors=True)

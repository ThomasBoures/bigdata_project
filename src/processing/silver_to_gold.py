"""Silver -> gold : taux de retard > 15 min par liaison en 2018-2019 et 2024-2025, et cause principale des retards.

Usage : python src/processing/silver_to_gold.py (après source src/setup/onyxia_init.sh)
"""

import os
import sys
import time
from datetime import datetime
from zoneinfo import ZoneInfo

from pyspark.sql import functions as F

sys.path.insert(0, os.path.dirname(__file__))
from spark_session import BUCKET, get_spark, s3_path  # noqa: E402

# on garde une liaison seulement si elle a au moins 20 mois exploitables sur les 24 de chaque période
MIN_MOIS = 20

CAUSES = {
    "prct_cause_externe": "externe",
    "prct_cause_infra": "infrastructure",
    "prct_cause_gestion_trafic": "gestion du trafic",
    "prct_cause_materiel_roulant": "matériel roulant",
    "prct_cause_gestion_gare": "gestion en gare",
    "prct_cause_prise_en_charge_voyageurs": "prise en charge voyageurs",
}


def taux_periode(df, debut, fin, p):
    """Trains circulés, trains en retard > 15 min et taux par liaison sur la période."""
    df = df.where((F.col("annee") >= debut) & (F.col("annee") <= fin))
    res = df.groupBy("liaison").agg(
        F.countDistinct("mois").alias("nb_mois_" + p),
        F.sum("nb_train_circule").alias("trains_" + p),
        F.sum("nb_train_retard_sup_15").alias("retards15_" + p),
    )
    res = res.withColumn("taux_" + p, F.round(F.col("retards15_" + p) / F.col("trains_" + p) * 100, 2))
    return res


def cause_principale(df, debut, fin, p):
    """Cause qui pèse le plus dans les retards de la période (parts pondérées par le nombre de retards du mois)."""
    df = df.where((F.col("annee") >= debut) & (F.col("annee") <= fin) & F.col("causes_valides"))
    parts = []
    for col in CAUSES:
        parts.append((F.sum(F.col(col) * F.col("nb_train_retard_sup_15")) / F.sum("nb_train_retard_sup_15")).alias(col))
    res = df.groupBy("liaison").agg(*parts)

    res = res.withColumn("part_max", F.greatest(*CAUSES.keys()))
    nom = F.lit(None)
    for col in CAUSES:
        nom = F.when(F.col(col) == F.col("part_max"), CAUSES[col]).otherwise(nom)
    res = res.withColumn("cause_" + p, nom).withColumn("part_cause_" + p, F.round("part_max", 1))
    return res.select("liaison", "cause_" + p, "part_cause_" + p)


t0 = time.time()
spark = get_spark("silver-to-gold", iceberg=False)
date = datetime.now(ZoneInfo("Europe/Paris")).strftime("%Y-%m-%d %H:%M:%S")
print(f"[{date}] namespace={BUCKET} spark={spark.version} master={spark.sparkContext.master}")

silver = spark.read.parquet(s3_path("silver", "regularite_tgv"))
# on enlève les lignes dont les comptages sont incohérents (drapeau calculé en silver)
ok = silver.where(F.col("comptages_valides")).cache()
print("Lignes silver :", silver.count(), "- lignes exploitables :", ok.count())

# table gold principale : une ligne par liaison présente sur les deux périodes
gold = taux_periode(ok, 2018, 2019, "p1").join(taux_periode(ok, 2024, 2025, "p2"), "liaison")
gold = gold.where((F.col("nb_mois_p1") >= MIN_MOIS) & (F.col("nb_mois_p2") >= MIN_MOIS))
gold = gold.withColumn("ecart_points", F.round(F.col("taux_p2") - F.col("taux_p1"), 2))
gold = gold.join(cause_principale(ok, 2018, 2019, "p1"), "liaison", "left")
gold = gold.join(cause_principale(ok, 2024, 2025, "p2"), "liaison", "left")
gold = gold.orderBy(F.col("ecart_points").desc())

dest = s3_path("gold", "degradation_liaisons")
gold.coalesce(1).write.mode("overwrite").parquet(dest)
gold = spark.read.parquet(dest)
n = gold.count()
print(f"Gold écrit : {dest} -> {n} liaisons ({time.time() - t0:.1f} s)")

print("Liaisons les plus dégradées (taux en %, écart en points) :")
gold.orderBy(F.col("ecart_points").desc()) \
    .select("liaison", "taux_p1", "taux_p2", "ecart_points", "cause_p2", "part_cause_p2").show(10, truncate=False)
print("Liaisons qui se sont améliorées :", gold.where("ecart_points < 0").count(), "sur", n)
print("Cause principale en 2024-2025 (nombre de liaisons) :")
gold.groupBy("cause_p2").count().orderBy(F.col("count").desc()).show(truncate=False)

# deuxième table : taux national par année, pour situer les résultats
annuel = ok.groupBy("annee").agg(F.sum("nb_train_circule").alias("trains"),
                                 F.sum("nb_train_retard_sup_15").alias("retards15"))
annuel = annuel.withColumn("taux", F.round(F.col("retards15") / F.col("trains") * 100, 2)).orderBy("annee")
annuel.coalesce(1).write.mode("overwrite").parquet(s3_path("gold", "taux_annuel"))
annuel.show()

print(f"Durée totale : {time.time() - t0:.1f} s")
spark.stop()

"""Vérification du gold avec DuckDB : on refait le calcul directement depuis le csv bronze (sans Spark ni silver)
et on compare avec la table gold.

Usage : python src/verification/verif_duckdb.py (après source src/setup/onyxia_init.sh)
"""

import os
import time
from datetime import datetime
from zoneinfo import ZoneInfo

import duckdb

BUCKET = os.environ["BUCKET"]
# sans INGEST_DATE on prend toutes les partitions et on garde la plus récente plus bas
DATE_BRONZE = os.environ.get("INGEST_DATE", "*")
BRONZE = os.environ.get("BRONZE_CSV", f"s3://{BUCKET}/project/bronze/regularite-mensuelle-tgv-aqst/"
                        f"ingest_date={DATE_BRONZE}/regularite-mensuelle-tgv-aqst.csv")
GOLD = os.environ.get("GOLD_PATH", f"s3://{BUCKET}/project/gold/degradation_liaisons/*.parquet")

t0 = time.time()
date = datetime.now(ZoneInfo("Europe/Paris")).strftime("%Y-%m-%d %H:%M:%S")
print(f"[{date}] namespace={BUCKET} duckdb={duckdb.__version__}")

con = duckdb.connect()
if BRONZE.startswith("s3://"):
    # connexion au S3 d'Onyxia avec les identifiants du service
    con.sql("INSTALL httpfs; LOAD httpfs;")
    con.execute("CREATE SECRET (TYPE s3, KEY_ID ?, SECRET ?, SESSION_TOKEN ?, ENDPOINT ?, URL_STYLE 'path', REGION ?)",
                [os.environ["AWS_ACCESS_KEY_ID"], os.environ["AWS_SECRET_ACCESS_KEY"],
                 os.environ.get("AWS_SESSION_TOKEN", ""), os.environ["AWS_S3_ENDPOINT"],
                 os.environ.get("AWS_DEFAULT_REGION", "us-east-1")])

if "*" in BRONZE:
    BRONZE = con.sql(f"SELECT max(file) FROM glob('{BRONZE}')").fetchall()[0][0]
    if BRONZE is None:
        raise SystemExit("Aucun csv bronze sur S3 : lancer d'abord bash src/ingestion/download_bronze.sh")
print("Fichier bronze :", BRONZE)

# lecture du csv brut (certains commentaires sont sur plusieurs lignes entre guillemets)
con.sql(f"CREATE TABLE brut AS SELECT * FROM read_csv('{BRONZE}', delim=';', header=true, quote='\"', escape='\"')")
print("Lignes du bronze :", con.sql("SELECT count(*) FROM brut").fetchall()[0][0])

# mêmes règles que dans silver mais réécrites en SQL : on garde les mois où les comptages sont cohérents
con.sql("""
    CREATE TABLE propre AS
    SELECT upper(regexp_replace(trim(gare_depart), '\\s+', ' ', 'g')) || ' -> '
             || upper(regexp_replace(trim(gare_arrivee), '\\s+', ' ', 'g')) AS liaison,
           date AS mois,
           CAST(substr(date, 1, 4) AS INTEGER) AS annee,
           nb_train_prevu - nb_annulation AS circules,
           nb_train_retard_sup_15 AS retards15
    FROM brut
    WHERE nb_train_prevu > 0
      AND nb_annulation >= 0 AND nb_annulation <= nb_train_prevu
      AND nb_train_retard_arrivee >= 0 AND nb_train_retard_sup_15 >= 0
      AND nb_train_retard_sup_15 <= nb_train_retard_arrivee
      AND nb_train_retard_arrivee <= nb_train_prevu - nb_annulation
""")
print("Lignes exploitables :", con.sql("SELECT count(*) FROM propre").fetchall()[0][0])

# taux par liaison sur 2018-2019 et 2024-2025 (au moins 20 mois sur chaque période)
con.sql("""
    CREATE TABLE verif AS
    WITH p1 AS (SELECT liaison, count(DISTINCT mois) AS mois, 100.0 * sum(retards15) / sum(circules) AS taux
                FROM propre WHERE annee IN (2018, 2019) GROUP BY liaison),
         p2 AS (SELECT liaison, count(DISTINCT mois) AS mois, 100.0 * sum(retards15) / sum(circules) AS taux
                FROM propre WHERE annee IN (2024, 2025) GROUP BY liaison)
    SELECT p1.liaison, p1.taux AS taux_p1, p2.taux AS taux_p2, p2.taux - p1.taux AS ecart
    FROM p1 JOIN p2 ON p1.liaison = p2.liaison
    WHERE p1.mois >= 20 AND p2.mois >= 20
""")

# comparaison avec la table gold faite par Spark
con.sql(f"CREATE TABLE gold AS SELECT * FROM read_parquet('{GOLD}')")
nb_gold, nb_verif, communes, ecart_max = con.sql("""
    SELECT (SELECT count(*) FROM gold), (SELECT count(*) FROM verif), count(*),
           max(abs(gold.ecart_points - verif.ecart))
    FROM gold JOIN verif ON gold.liaison = verif.liaison
""").fetchall()[0]
print(f"Liaisons gold (Spark) : {nb_gold} - recalculées (DuckDB) : {nb_verif} - en commun : {communes}")
print(f"Plus grande différence sur l'écart : {ecart_max:.4f} point (les taux du gold sont arrondis à 0,01)")

print("Top 5 recalculé par DuckDB :")
con.sql("""SELECT liaison, round(taux_p1, 2) AS taux_p1, round(taux_p2, 2) AS taux_p2, round(ecart, 2) AS ecart
           FROM verif ORDER BY ecart DESC LIMIT 5""").show()

if nb_gold == nb_verif == communes and ecart_max < 0.02:
    print("VERIFICATION OK : DuckDB retrouve les mêmes liaisons et les mêmes écarts que Spark")
else:
    print("VERIFICATION KO : résultats différents entre Spark et DuckDB")
print(f"Durée : {time.time() - t0:.1f} s")

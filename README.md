# Framework Big Data : ponctualité des TGV par liaison (2018-2026)

## Auteurs

- BOURES Thomas
- HÉRY Aurèle

## Prérequis

- Compte Onyxia avec un service `vscode-pyspark` (valeurs par défaut : limite 2 CPU, 2 Go RAM) et son bucket S3 personnel
- Outils fournis par l'image : `aws` CLI, `kubectl`, `uv`, `pyspark` (Spark 4.3), `duckdb`
- Accès réseau à la source du dataset (ressources.data.sncf.com)

## Dataset

| Nom | URL | Licence | Date de téléchargement | Taille brute |
|-----|-----|---------|------------------------|--------------|
| SNCF Voyageurs, Régularité mensuelle TGV par liaisons (`regularite-mensuelle-tgv-aqst`), 12 907 lignes, 2018-01 → 2026-09 | https://ressources.data.sncf.com/explore/dataset/regularite-mensuelle-tgv-aqst/ | ODbL | 2026-11-27 | 2,9 Mo (CSV `;`) |

## Problématique

Entre 2018-2019 et 2024-2025, quelles liaisons TGV ont le plus dégradé leur taux de trains arrivés avec plus de 15 minutes de retard ? Pour ces liaisons, quelle catégorie de cause (externe, infrastructure, gestion du trafic, matériel roulant, gare, voyageurs) pèse le plus dans les retards ? Le résultat est une table gold par liaison (taux par période, écart, cause dominante), recalculée de façon indépendante avec DuckDB pour vérifier le résultat.

## Chemins S3

- Bucket : `s3://user-a-hery-ece` (run du 11/12 ; le run du 27/11 était dans `s3://user-t-boures-ece`, chez un autre utilisateur c'est `s3://user-<username>`)
- Brut : `s3://user-a-hery-ece/project/bronze/regularite-mensuelle-tgv-aqst/ingest_date=AAAA-MM-JJ/`
- Traité : `s3://user-a-hery-ece/project/silver/` (Parquet + `_qualite/`), `s3://user-a-hery-ece/project/gold/` (`degradation_liaisons`, `taux_annuel`)

## Reproduction

```bash
# 1. Cloner le dépôt dans le service Onyxia et initialiser l'environnement
cd /home/onyxia/work && git clone https://github.com/ThomasBoures/bigdata_project.git
cd bigdata_project && source src/setup/onyxia_init.sh

# 2. Ingestion : télécharger les données brutes et les déposer sur S3 (bronze)
bash src/ingestion/download_bronze.sh

# 3. Traitement : bronze -> silver (Parquet par année + rapport qualité dans silver/_qualite/)
python -u src/processing/bronze_to_silver.py 2>&1 | grep -v WARN | tee ~/work/silver_run.log
#    silver -> gold (taux > 15 min par liaison 2018-19 / 2024-25, écart, cause dominante)
python -u src/processing/silver_to_gold.py 2>&1 | grep -v WARN | tee ~/work/gold_run.log

# 4. Vérification indépendante d'un résultat : recalcul avec DuckDB depuis le CSV bronze (dernière partition), comparaison avec gold
python src/verification/verif_duckdb.py | tee ~/work/verif_duckdb.log

# 5. (facultatif) Test 100x : 100 copies du CSV, temps DuckDB / Spark à x1 et x100
python -u src/verification/test_x100.py 2>&1 | grep -v WARN | tee ~/work/test_x100.log
```

Relance : chaque étape écrase ses sorties, ce qui permet de la relancer seule sans rien nettoyer avant. En cas d'erreur
`ExpiredToken`/`403`, redémarrer le service Onyxia pour renouveler les identifiants S3 temporaires.

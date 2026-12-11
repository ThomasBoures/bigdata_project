# Journal de bord (matière première du rapport de 4 pages)

À remplir au fil de l'eau : chaque section correspond à une exigence du rapport.

## Choix du dataset et de la problématique

- Dataset retenu : SNCF Voyageurs, « Régularité mensuelle TGV par liaisons » (AQST), export CSV `;` téléchargé le
  2026-11-27 (mise à jour source : 2026-10-02), sha256 `ea357724…8e5a559`.
- Pourquoi : 2,9 Mo (dans [1 ; 5] Mo), licence ODbL, données réelles et non vues en module ; 9 ans × 130 liaisons
  permettent une comparaison avant/après Covid ; nombreux défauts de qualité réels (voir plus bas).
- Schéma : 12 907 lignes, 26 colonnes. Clé = (`date` AAAA-MM, `gare_depart`, `gare_arrivee`) ; `service`
  (National 11 339 / International 1 568) ; volumes (`nb_train_prevu`, `nb_annulation`, `nb_train_retard_arrivee`,
  `nb_train_retard_sup_15/30/60`) ; retards moyens en min ; 6 parts de causes `prct_cause_*` (%) ; 3 colonnes de
  commentaires libres. 59 gares, 2018-01 → 2026-09.
- Problématique : voir README (dégradation du taux de retard > 15 min entre 2018-19 et 2024-25, cause dominante).

## Choix techniques et alternatives (avec NOS mesures)

| Étape | Choix retenu | Alternative testée | Mesure (temps, taille, ...) | Raison du rejet |
|-------|--------------|--------------------|-----------------------------|-----------------|
| Parallélisme Spark (silver) | `local[2]` = quota CPU du pod (cgroup `cpu.max`) | `local[*]` | `os.cpu_count()` = 24 (cœurs du nœud) → 24 tâches dans un pod de 2 cœurs / 2 Go : pod tué (OOM), service redémarré | dépasse la limite mémoire du pod |
| Rapport qualité silver | 1 seule agrégation (`sum(when(règle))` par règle) + 2 `groupBy` | 1 `count()` par règle (16 jobs Spark) | 16 jobs : OOM après l'écriture silver ; 1 passe : run complet en 62,2 s, mémoire conteneur médiane 1 959 Mo, cache disque compris (limite 2 000 Mo) | chaque job alloue plans + codegen ; trop lourd sur 2 Go |
| Mémoire JVM driver | heap 512m + hors heap plafonné (`SerialGC`, `TieredStopAtLevel=1`, métaspace 320m, code cache 96m, direct 128m) | heap 768m par défaut | JVM ≈ 950 Mo de RSS pour 512m de heap ; l'IDE (code-server) occupe déjà ≈ 1 Go | le heap n'est qu'une partie de la mémoire réelle |
| Format silver | Parquet snappy partitionné par `annee` (9 fichiers) | CSV brut | CSV 2,8 Mo → Parquet 1,1 Mio (÷ 2,5) ; typé, colonnes lisibles séparément | CSV non typé, relu en entier à chaque requête |
| Moteur de vérification | DuckDB (SQL direct sur le CSV bronze du S3) | Spark | même calcul annuel : DuckDB 0,2 s, Spark 7,5 s sur le CSV ; 4,4 s contre 10,8 s sur 100 copies (`test_x100.py`) | Spark garde son coût fixe de démarrage, sans intérêt à cette taille ; il sert pour le pipeline, DuckDB pour recalculer à part |

## Problèmes de qualité des données

| Problème | Exemple réel | Lignes touchées | Traitement appliqué |
|----------|--------------|-----------------|---------------------|
| Commentaires multi-lignes entre guillemets (casse une lecture ligne à ligne) | 2018-01 LE MANS → PARIS MONTPARNASSE | 351 | Spark `multiLine=true`, `escape='"'` : 12 907 lignes lues, 0 corrompue |
| Faux doublon sur (mois, gare_depart, gare_arrivee) : même liaison en service National ET International | 2025-07 PARIS LYON → MACON LOCHE | 84 (42 clés, 2025-07 à 09) | conservées : la vraie clé inclut `service` (0 doublon sur la clé à 4 colonnes) |
| Colonne recopiée : `retard_moyen_trains_retard_sup15` = `retard_moyen_tous_trains_arrivee` | valeur identique à la colonne voisine | 2 135 | valeur → NULL |
| Somme des 6 causes hors [99 ; 101] % | 2018-03 MARSEILLE ST CHARLES → TOURCOING : 0 % | 281 (dont 272 à somme nulle) | `causes_valides = false` |
| Retard moyen « tous trains » négatif | avance moyenne à l'arrivée | 278 | conservé (une avance est plausible) |
| Retards > 60 min > retards > 30 min (incohérent) | | 354 | signalé, colonne non utilisée |
| Aucun train prévu (`nb_train_prevu = 0`) | 73 lignes, toutes en 2020 (confinement) | 73 | `comptages_valides = false` (taux non défini) |
| Annulations > trains prévus | 2020-04 PARIS MONTPARNASSE → ST MALO : 0 prévu, 8 annulés | 63 | `comptages_valides = false` |
| Comptage négatif | 2025-01 LAUSANNE → PARIS LYON : `nb_train_retard_sup_30` = -4 | 43 | valeur → NULL |
| Retards > 15 min > trains en retard à l'arrivée | | 31 | `comptages_valides = false` |
| Retard moyen des trains en retard négatif | | 10 | valeur → NULL |
| Colonnes de commentaires toujours vides | `commentaire_annulation`, `commentaire_retards_depart` | 12 907 / 12 907 | colonnes supprimées en silver |

Comptes produits par Spark (`bronze_to_silver.py`, run du 2026-11-27 13:17, rapport écrit dans
`silver/_qualite/regularite_tgv/`). Lignes silver exploitables : **12 803** pour le taux > 15 min, **12 597** pour les
causes (sur 12 907). Lignes valides par année : 2018 1 554/1 560, 2019 1 469/1 476, 2020 1 385/1 476 (Covid),
2021 1 449/1 449, puis 100 % de 2022 à 2026.

## Incidents d'exécution

- Pod `vscode-pyspark` réellement limité à **2 cœurs / 2 Go** (`/sys/fs/cgroup/cpu.max`, `memory.max`) et non
  4 cœurs / 4 Go. Spark ne voit que le nœud (24 cœurs). 3 runs tués par OOM avant correctif (voir tableau des
  alternatives). Le service redémarre et `/tmp` est perdu : logs à écrire dans `~/work`.
- Image : Spark **4.3.0** (et non 4.1). Le catalogue Iceberg prévu au départ n'a jamais servi, on l'a retiré de `spark_session.py`.
- Temps du run silver (2 cœurs) : démarrage + lecture bronze 23,4 s ; nettoyage + écriture silver 25,2 s ;
  total 62,2 s (relecture de contrôle comprise).
- 2026-12-02 : en relançant le service, l'install Helm `vscode-pyspark-446809` a échoué (PVC jamais créé). Le pod
  est resté en Pending et a pris le quota CPU, et la release n'apparaissait pas dans « Mes services ». Il a fallu
  demander à l'admin un `helm uninstall`. Service relancé le 2026-12-11 (2 cœurs / 2 Go, PVC 10 Gi).
- 2026-12-11 : le préfixe `project/` n'était plus dans le bucket (bronze et silver du 27/11 effacés). On a rejoué
  tout le pipeline avec les scripts du dépôt : nouveau téléchargement (même sha256 `ea357724…8e5a559`, donc même
  fichier qu'au 27/11), silver en 52,8 s, gold en 34,0 s, vérification DuckDB en 0,6 s. Les comptes qualité sont
  identiques au run du 27/11, ce qui montre que le pipeline se rejoue à l'identique depuis zéro.

## Résultats et vérification indépendante

- Résultat principal (gold `degradation_liaisons`, run du 2026-12-11 18:40) : 121 liaisons ont au moins 20 mois
  exploitables sur chacune des deux périodes. 71 se sont améliorées entre 2018-2019 et 2024-2025, les 50 autres ont
  un écart positif ou nul.

| Liaison | Taux > 15 min 2018-19 | 2024-25 | Écart (points) | Cause principale 2024-25 (part) |
|---------|----------------------|---------|----------------|----------------------------------|
| PARIS EST → STUTTGART | 13,72 % | 37,44 % | +23,72 | externe (58,9 %) |
| PARIS EST → FRANCFORT | 13,88 % | 24,16 % | +10,28 | externe (42,1 %) |
| BORDEAUX ST JEAN → TOURCOING | 12,50 % | 20,09 % | +7,59 | gestion du trafic (25,1 %) |
| GRENOBLE → PARIS LYON | 9,37 % | 14,30 % | +4,93 | gestion du trafic (29,2 %) |
| MARSEILLE ST CHARLES → TOURCOING | 13,98 % | 18,32 % | +4,34 | gestion du trafic (24,6 %) |

- Cause principale en 2024-2025 sur les 121 liaisons : gestion du trafic 45, infrastructure 34, matériel roulant 23,
  externe 19. Les deux liaisons les plus dégradées vont vers l'Allemagne et c'est la cause externe qui domine.
- Taux national par année (table gold `taux_annuel`) : 2018 12,15 %, 2019 9,57 %, 2020 8,14 %, 2021 8,29 %,
  2022 10,54 %, 2023 10,79 %, 2024 9,80 %, 2025 11,32 %, 2026 (janvier à septembre) 14,35 %.
- Vérification indépendante : `verif_duckdb.py` refait le calcul avec DuckDB directement depuis le CSV bronze sur
  S3, sans Spark ni silver, avec les règles de nettoyage réécrites en SQL. Il retrouve 12 907 lignes brutes et
  12 803 exploitables (comme Spark), et les 121 mêmes liaisons. La plus grande différence sur l'écart est de
  0,0086 point, qui vient de l'arrondi à 0,01 des taux du gold. Même top 5. Durée 0,6 s.

## Limites

- Le taux est calculé sur les trains qui ont circulé (prévus − annulés) : un train annulé ne compte pas comme un
  retard, alors que pour le voyageur c'est pire.
- Les causes sont des parts en % publiées par l'AQST pour chaque mois. On les pondère par le nombre de retards
  > 15 min du mois mais on n'a pas le détail train par train, donc la cause principale reste une estimation.
- Seules les liaisons avec au moins 20 mois exploitables sur chaque période sont gardées (121) : les liaisons
  ouvertes récemment ou avec beaucoup de trous ne sont pas dans le résultat.
- 2020-2021 (Covid) sont hors des périodes comparées, et 2026 n'est que partiel (janvier à septembre).
- Les commentaires libres des retards ne sont pas analysés.
- Les écarts de taux ne disent pas pourquoi une liaison se dégrade, seulement quelle catégorie de cause pèse le plus.

## Et si le dataset était 100× plus gros ?

- Mesure faite sur Onyxia (`src/verification/test_x100.py`, 2026-12-11 18:45, 2 cœurs / 2 Go) : 100 copies du CSV,
  291 Mo et 1 283 400 lignes avec des trains prévus, même calcul du taux annuel avec les deux moteurs (mêmes taux trouvés).

| Taille | DuckDB | Spark `local[2]` |
|--------|--------|------------------|
| x1 (2,9 Mo) | 0,2 s | 7,5 s |
| x100 (291 Mo, 100 fichiers) | 4,4 s (× 23,9) | 10,8 s (× 1,4) |

- Sur le petit fichier, Spark passe presque tout son temps en coût fixe (démarrage du job), c'est pour ça que son
  temps augmente peu. DuckDB reste plus rapide à 291 Mo sur un seul pod.
- À 100× le pipeline tiendrait encore dans le pod, mais la mémoire de 2 Go deviendrait la limite avant le CPU : on
  l'a déjà vu avec les OOM du silver. Pour aller plus loin il faudrait lancer Spark avec des executors Kubernetes au
  lieu de `local[2]`.
- Le CSV multi-lignes (`multiLine=true`) ne peut pas être découpé par Spark : un gros fichier unique serait lu par
  une seule tâche. Il vaudrait mieux recevoir plusieurs fichiers ou convertir en Parquet dès l'ingestion.
- Le silver est déjà en Parquet partitionné par année et le rapport qualité se fait en une seule agrégation, ce qui
  passe mieux à l'échelle que les 16 jobs du début.

## Index des preuves (`evidence/`)

| Fichier | Contenu | Composant | Date |
|---------|---------|-----------|------|
| 01_bronze_s3.png | Ingestion : téléchargement, contrôle taille, dépôt et listing bronze (namespace + heure) | S3 (aws CLI) | 2026-11-27 10:32 |
| 02_silver_s3.png | Listing silver : 9 Parquet par année + rapport qualité, 12 objets, 1,1 MiB (namespace + heure) | S3 (aws CLI) | 2026-11-27 13:35 |
| 03_spark_silver_run.png | Trace du job Spark bronze → silver du 13:17 (namespace, Spark 4.3.0, rapport qualité, lignes valides par année, 62,2 s), affichée à 13:35 | Spark | 2026-11-27 13:35 |
| 04_gold_s3.png | Listing complet de `project/` après le run du 11/12 : bronze, silver, rapport qualité et gold (18 objets, 3,9 MiB) | S3 (aws CLI) | 2026-12-11 18:42 |
| 05_spark_gold_run.png | Trace du job Spark silver → gold du 18:40 (namespace, Spark 4.3.0, 121 liaisons, top 10, causes, 34,0 s) | Spark | 2026-12-11 18:42 |
| 06_duckdb_verif.png | Vérification DuckDB depuis le CSV bronze : 121 liaisons communes, écart max 0,0086 point, VERIFICATION OK | DuckDB | 2026-12-11 18:47 |
| 07_test_x100.png | Test 100× : 291 Mo, temps DuckDB et Spark à x1 et x100, mêmes taux | DuckDB + Spark | 2026-12-11 18:45 |

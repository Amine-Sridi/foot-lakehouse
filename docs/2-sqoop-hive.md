# PostgreSQL, Sqoop et Hive (TP2, sections 2 et 3)

**À quoi ça sert ici.** PostgreSQL joue le rôle de la base de l'organisateur : équipes, matchs, types d'action. Sqoop copie ces tables vers HDFS. Hive permet d'interroger en SQL ces fichiers et les tables du lakehouse.

| Notion du TP2 | Où la voir dans `hive/demo_hive.hql` |
|---|---|
| Table externe | 1. `actions_txt` décrit un fichier déjà sur HDFS |
| Parquet et ORC | 2. mêmes données, tailles comparées par la démo |
| Partitionnement dynamique | 3. un dossier par jour de match |
| Bucketing et échantillon | 4. 8 fichiers, lecture d'un seul |
| CBO et PPD | 5. statistiques puis `EXPLAIN` |
| Table Iceberg | 6. deux écritures, deux snapshots |

**Lancer :** `python demo.py postgres`, `python demo.py sqoop`, `python demo.py hive`

**Résultat attendu :** `Retrieved 64 records` pour Sqoop, 227 479 actions pour Hive.

**Mesuré sur le cluster :** les mêmes données prennent 15,3 Mo en texte, 1,4 Mo en Parquet et 0,6 Mo en ORC.

**Question possible : pourquoi un dossier par jour et pas par match ?** Un dossier par match ferait 62 petits dossiers pour peu de données. Le jour regroupe plusieurs matchs, et c'est un filtre naturel.

**Choix technique.** Hive exécute ses requêtes avec Tez en mode local, dans son conteneur, ce qui évite de réserver de la mémoire YARN. Ses tables sont bien sur HDFS.

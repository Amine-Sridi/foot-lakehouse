# Bilan des preuves

Genere par `demo.py` : les commandes et leurs sorties, sans les lignes de telechargement et de progression.

| Etape | Technologie | Ce que cela prouve | Resultat | Duree | Preuve |
|---|---|---|---|---|---|
| 1. verifier | Docker | Docker est pret | REUSSI | 1 s | [01_verifier.txt](01_verifier.txt) |
| 2. demarrer | Docker Compose | Le cluster batch demarre | REUSSI | 783 s | [02_demarrer.txt](02_demarrer.txt) |
| 3. donnees | Python | Les donnees brutes depassent 100 Mo | REUSSI | 96 s | [03_donnees.txt](03_donnees.txt) |
| 4. hdfs | HDFS (TP1) | Les fichiers sont stockes et sains sur HDFS | REUSSI | 37 s | [04_hdfs.txt](04_hdfs.txt) |
| 5. mapreduce | MapReduce + YARN (TP1) | Deux programmes Java tournent sur YARN | REUSSI | 41 s | [05_mapreduce.txt](05_mapreduce.txt) |
| 6. postgres | PostgreSQL (TP2) | Le referentiel est charge | REUSSI | 0 s | [06_postgres.txt](06_postgres.txt) |
| 7. sqoop | Sqoop (TP2) | PostgreSQL est importe dans HDFS | REUSSI | 64 s | [07_sqoop.txt](07_sqoop.txt) |
| 8. hive | Hive (TP2) | Formats, partitions, buckets, CBO, table Iceberg | REUSSI | 43 s | [08_hive.txt](08_hive.txt) |
| 9. bronze | Spark + Iceberg (TP2-3) | Couche Bronze | REUSSI | 30 s | [09_bronze.txt](09_bronze.txt) |
| 10. silver | Spark + Iceberg (TP2-3) | Couche Silver : qualite et partitionnement cache | REUSSI | 36 s | [10_silver.txt](10_silver.txt) |
| 11. gold | Spark + Iceberg (TP2-3) | Couche Gold : reponse metier et portrait des 32 equipes | REUSSI | 35 s | [11_gold.txt](11_gold.txt) |
| 12. deux_moteurs | Hive + Iceberg (TP3) | Hive relit les tables ecrites par Spark | REUSSI | 41 s | [12_deux_moteurs.txt](12_deux_moteurs.txt) |
| 13. kafka | Kafka KRaft (TP3) | 3 noeuds, replication, panne d'un noeud | REUSSI | 212 s | [13_kafka.txt](13_kafka.txt) |
| 14. cassandra | Cassandra (TP4) | Tables orientees requetes | REUSSI | 23 s | [14_cassandra.txt](14_cassandra.txt) |
| 15. direct | Kafka -> Spark Streaming -> Cassandra (TP3-4) | Deux matchs en direct, alertes, tableau de bord | REUSSI | 244 s | [15_direct.txt](15_direct.txt) |
| 16. groupes | Consommateurs Kafka (TP3) | Partage des partitions dans un groupe | REUSSI | 29 s | [16_groupes.txt](16_groupes.txt) |
| 17. reconciliation | Architecture Lambda (TP4) | Vue temps reel = vue batch | REUSSI | 47 s | [17_reconciliation.txt](17_reconciliation.txt) |
| 18. iceberg | Iceberg (TP2-3) | Time travel, evolution, rollback, compaction | REUSSI | 35 s | [18_iceberg.txt](18_iceberg.txt) |

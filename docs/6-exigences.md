# Exigences du cahier des charges et des TPs

| Exigence | Réalisation | Étape de `demo.py` |
|---|---|---|
| Au moins 100 Mo de données brutes | 200 Mo de JSON réel | donnees |
| Cluster conteneurisé reproductible | `docker-compose.yml`, versions fixées | demarrer |
| Hadoop, YARN | HDFS et 2 programmes MapReduce | hdfs, mapreduce |
| PostgreSQL | Référentiel et catalogue Hive | postgres |
| Sqoop | 3 tables importées | sqoop |
| Hive | Formats, partitions, buckets, CBO, PPD | hive |
| Lakehouse Iceberg Bronze/Silver/Gold | 3 jobs Spark | bronze, silver, gold |
| Contrôles de qualité | Bilan chiffré et réconciliation | silver, reconciliation |
| Kafka | 3 nœuds KRaft, panne simulée, groupes | kafka, groupes |
| Spark Structured Streaming vers Iceberg | Archive du direct | direct |
| Cassandra | 7 tables orientées requêtes | cassandra, direct |
| Tableau de bord en temps réel | WebSocket, port 3000 | direct |
| Mesures de performance (optionnel) | Durée de chaque étape, délai du flux | `preuves/BILAN.md`, direct |
| Bonus : détection d'anomalies | Alerte à 2 écarts-types | direct |
| Bonus : portrait des 32 équipes | Table Gold `stats_equipe`, page `/equipes` | gold, direct |

**Non réalisé :** Airflow, Prometheus et Grafana, machine learning (bonus facultatifs).

| TP | Notions reprises | Adaptation |
|---|---|---|
| TP1 | HDFS, MapReduce, YARN, les deux exercices | Mémoire YARN réduite pour un PC portable |
| TP2 | Tables externes, formats, partitions, buckets, CBO, PPD, Sqoop, Iceberg, Médaillon, évolutions | Un seul PostgreSQL pour deux bases |
| TP3 | DataFrames, job batch, time travel, KRaft, réplication, groupes, streaming vers Iceberg, jointure flux-statique | Bibliothèques incluses dans l'image Spark |
| TP4 | Couches batch, vitesse et service, Cassandra, tableau de bord | Python au lieu de Java et Spring Boot |

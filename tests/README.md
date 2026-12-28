# Tests sans cluster

`python -m pytest -q tests` (avec `pip install pyspark==3.5.3 pytest` et Java 17) vérifie les règles de calcul avec Spark en local :

1. Bronze vers Silver ne perd aucune ligne (227 479).
2. Les buts calculés correspondent au score officiel des 64 matchs.
3. Le direct, avec doublons et retards, donne les mêmes chiffres que le batch.

Ces tests ne couvrent pas Kafka, Cassandra, Hive ni Iceberg : c'est le rôle de `demo.py`.

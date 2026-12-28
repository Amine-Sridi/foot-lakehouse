-- Hive relit les tables Iceberg ecrites par Spark : deux moteurs, une seule copie des donnees.
-- La table est declaree par son emplacement ; Hive en deduit les colonnes grace aux metadonnees Iceberg.
CREATE DATABASE IF NOT EXISTS silver;
CREATE DATABASE IF NOT EXISTS gold;

DROP TABLE IF EXISTS silver.actions;
CREATE EXTERNAL TABLE silver.actions
STORED BY 'org.apache.iceberg.mr.hive.HiveIcebergStorageHandler'
LOCATION 'hdfs://namenode:9000/lakehouse/silver/actions'
TBLPROPERTIES ('iceberg.catalog'='location_based_table', 'external.table.purge'='false');

DROP TABLE IF EXISTS gold.classement;
CREATE EXTERNAL TABLE gold.classement
STORED BY 'org.apache.iceberg.mr.hive.HiveIcebergStorageHandler'
LOCATION 'hdfs://namenode:9000/lakehouse/gold/classement'
TBLPROPERTIES ('iceberg.catalog'='location_based_table', 'external.table.purge'='false');

-- Hive ne connait pas les statistiques d'une table ecrite par Spark : sans cette ligne,
-- il repond 0 a COUNT(*) sans lire la table.
SET hive.compute.query.using.stats=false;
DESCRIBE silver.actions;
SELECT COUNT(*) AS actions_silver FROM silver.actions;
SELECT equipe, nb_matchs, points, tirs, buts, points_par_match
FROM gold.classement ORDER BY points_par_match DESC LIMIT 5;

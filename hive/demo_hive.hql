-- TP2 sections 2 et 4, sur les actions de football. Donnees : 62 matchs, une ligne par action.
CREATE DATABASE IF NOT EXISTS demo_hive;
USE demo_hive;

-- 1. Table EXTERNE en texte : Hive decrit un fichier deja present sur HDFS, sans le copier
DROP TABLE IF EXISTS actions_txt;
CREATE EXTERNAL TABLE actions_txt (
    jour STRING, heure STRING, id_match INT, equipe STRING, type_action STRING, joueur STRING, minute_jeu INT
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY '\t'
STORED AS TEXTFILE
LOCATION 'hdfs://namenode:9000/football/texte';
SELECT COUNT(*) AS nb_actions, COUNT(DISTINCT id_match) AS nb_matchs FROM actions_txt;

-- 2. Formats en colonnes : memes donnees en Parquet et en ORC
DROP TABLE IF EXISTS actions_parquet;
CREATE TABLE actions_parquet STORED AS PARQUET AS SELECT * FROM actions_txt;
DROP TABLE IF EXISTS actions_orc;
CREATE TABLE actions_orc STORED AS ORC AS SELECT * FROM actions_txt;

-- 3. Partitionnement dynamique : un dossier HDFS par jour de match
DROP TABLE IF EXISTS actions_par_jour;
CREATE TABLE actions_par_jour (id_match INT, equipe STRING, type_action STRING, joueur STRING, minute_jeu INT)
PARTITIONED BY (jour STRING) STORED AS ORC;
SET hive.exec.dynamic.partition.mode=nonstrict;
INSERT OVERWRITE TABLE actions_par_jour PARTITION (jour)
SELECT id_match, equipe, type_action, joueur, minute_jeu, jour FROM actions_txt;
SHOW PARTITIONS actions_par_jour;

-- 4. Bucketing : 8 fichiers, repartis par hachage de id_match
DROP TABLE IF EXISTS actions_buckets;
CREATE TABLE actions_buckets (id_match INT, equipe STRING, type_action STRING, minute_jeu INT)
CLUSTERED BY (id_match) INTO 8 BUCKETS STORED AS ORC;
INSERT INTO actions_buckets SELECT id_match, equipe, type_action, minute_jeu FROM actions_txt;
SELECT COUNT(*) AS lignes_bucket_3 FROM actions_buckets TABLESAMPLE (BUCKET 3 OUT OF 8 ON id_match);

-- 5. Optimiseur (CBO) et filtre pousse vers le stockage (PPD)
SET hive.cbo.enable=true;
SET hive.optimize.ppd=true;
SET hive.optimize.index.filter=true;
ANALYZE TABLE actions_orc COMPUTE STATISTICS FOR COLUMNS;
EXPLAIN SELECT COUNT(*) FROM actions_orc WHERE equipe = 'Tunisie' AND type_action = 'Tir';
SELECT equipe, COUNT(*) AS tirs FROM actions_orc WHERE type_action = 'Tir'
GROUP BY equipe ORDER BY tirs DESC LIMIT 5;

-- 6. Table Iceberg creee DEPUIS HIVE : deux ecritures = deux snapshots
DROP TABLE IF EXISTS essai_iceberg;
CREATE TABLE essai_iceberg (id INT, texte STRING) STORED BY ICEBERG TBLPROPERTIES ('format-version'='2');
INSERT INTO essai_iceberg VALUES (1, 'premier commit');
INSERT INTO essai_iceberg VALUES (2, 'second commit');
SELECT * FROM essai_iceberg;
SELECT snapshot_id, parent_id, operation FROM demo_hive.essai_iceberg.snapshots;

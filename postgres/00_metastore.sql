-- Seconde base du meme serveur : le catalogue (metastore) de Hive.
CREATE USER hive WITH PASSWORD 'hive_password';
CREATE DATABASE metastore OWNER hive;

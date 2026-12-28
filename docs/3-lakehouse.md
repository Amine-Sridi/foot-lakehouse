# Lakehouse Iceberg : Bronze, Silver, Gold (TP2 section 4, TP3 section 2)

![Médaillon](schemas/2-medaillon.svg)

| Couche | Fichier | Ce qu'elle fait |
|---|---|---|
| Bronze | `spark/01_bronze.py` | Copie le JSON et les tables Sqoop, sans rien corriger |
| Silver | `spark/02_silver.py` | Contrôle la qualité, retire les doublons, reconstruit la date, ajoute les noms |
| Gold | `spark/03_gold.py` | Calcule les tranches de 5 minutes et l'habitude de chaque équipe |

**Un vrai problème corrigé en Silver.** Dans la source, le chronomètre repart à zéro à la deuxième période. Sans correction, la 1re et la 46e minute auraient la même heure. Silver ajoute la durée des périodes précédentes et la pause.

**Ce qu'Iceberg apporte** (`spark/06_demo_iceberg.py`) : versions de la table, retour dans le temps, ajout de colonne sans réécriture, changement de partitionnement, annulation d'une écriture, regroupement des petits fichiers.

**Lancer :** `python demo.py bronze`, puis `silver`, `gold`, `deux_moteurs`, et `iceberg` à la fin.

**Écart avec le TP3 : le catalogue.** Le TP3 relie Spark au Hive Metastore. Avec Hive 4.0.1 et Spark 3.5.3, cela échoue sur notre cluster : `Invalid method name: 'get_table'`. Le catalogue Iceberg est donc rangé sur HDFS (`/lakehouse`), et Hive relit les mêmes tables par leur emplacement (`hive/verifier_lakehouse.hql`). Le principe reste celui du TP : deux moteurs, une seule copie des données.

**Question possible : pourquoi ne pas supprimer les actions sans joueur ?** Il y en a 1 076. Ce ne sont pas des erreurs : un coup d'envoi ou un changement tactique n'a pas de joueur. On les garde, et elles valent 0 point.

**Question possible : pourquoi `bucket(4, id_match)` ?** Il limite le nombre de dossiers par jour. Un dossier par match créerait beaucoup de petits fichiers.

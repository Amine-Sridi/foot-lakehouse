"""DEMONSTRATION ICEBERG (TP2 section 4, TP3 section 2.4) : snapshots, time travel, evolution, compaction."""
from pyspark.sql import SparkSession

from commun import CATALOGUE as C, titre


def main():
    spark = SparkSession.builder.appName("06_demo_iceberg").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    table = f"{C}.silver.actions"

    titre("1. Snapshots : chaque ecriture cree une version")
    # Seulement les versions de la table actuelle (createOrReplace garde aussi l'ancien historique).
    versions = spark.sql(f"""SELECT h.made_current_at, s.snapshot_id, s.operation, s.summary['total-records'] AS lignes
                             FROM {table}.history h JOIN {table}.snapshots s USING (snapshot_id)
                             ORDER BY h.made_current_at""")
    versions.show(truncate=False)

    titre("2. Time travel : relire la table telle qu'elle etait")
    lignes = versions.collect()
    for r in lignes[-2:]:
        n = spark.sql(f"SELECT COUNT(*) FROM {table} VERSION AS OF {r.snapshot_id}").first()[0]
        t = spark.sql(f"SELECT COUNT(*) FROM {table} VERSION AS OF {r.snapshot_id} WHERE equipe = 'Tunisie'").first()[0]
        print(f"version {r.snapshot_id} ({r.operation:<9}) : {n} actions, dont {t} pour la Tunisie")

    demo = f"{C}.silver.demo_evolution"
    spark.sql(f"DROP TABLE IF EXISTS {demo} PURGE")
    spark.sql(f"""CREATE TABLE {demo} USING iceberg PARTITIONED BY (days(ts_action))
                  TBLPROPERTIES ('format-version'='2') AS
                  SELECT id_action, ts_action, equipe, minute, points_attaque FROM {table}""")
    fichiers = lambda: {r[0] for r in spark.sql(f"SELECT file_path FROM {demo}.files").collect()}
    avant = fichiers()

    titre("3. Evolution du schema, sans reecrire les donnees")
    spark.sql(f"ALTER TABLE {demo} ADD COLUMN commentaire STRING")
    spark.sql(f"ALTER TABLE {demo} RENAME COLUMN points_attaque TO points")
    spark.sql(f"ALTER TABLE {demo} ALTER COLUMN minute TYPE BIGINT")
    spark.sql(f"DESCRIBE {demo}").show(12, truncate=False)

    titre("4. Evolution du partitionnement : jour -> mois")
    spark.sql(f"ALTER TABLE {demo} REPLACE PARTITION FIELD days(ts_action) WITH months(ts_action)")
    print(f"fichiers avant : {len(avant)} | fichiers inchanges apres les evolutions : {len(avant & fichiers())}")
    spark.sql(f"""INSERT INTO {demo} VALUES ('demo', TIMESTAMP '2022-12-31 10:00:00', 'Tunisie', 1, 0, 'nouvelle ligne')""")
    spark.sql(f"SELECT spec_id, COUNT(*) AS fichiers FROM {demo}.files GROUP BY spec_id ORDER BY spec_id").show()

    titre("5. Retour en arriere (rollback) : on annule la derniere ecriture")
    v = spark.sql(f"SELECT snapshot_id FROM {demo}.snapshots ORDER BY committed_at").collect()
    n1 = spark.table(demo).count()
    spark.sql(f"CALL {C}.system.rollback_to_snapshot('silver.demo_evolution', {v[0][0]})")
    spark.sql(f"REFRESH TABLE {demo}")
    print(f"lignes avant : {n1} | apres le retour en arriere : {spark.table(demo).count()}")

    flux = f"{C}.bronze.actions_flux"
    if spark.catalog.tableExists(flux):
        titre("6. Compaction des petits fichiers crees par le temps reel")
        n = lambda: spark.sql(f"SELECT COUNT(*) FROM {flux}.files").first()[0]
        a = n()
        spark.sql(f"CALL {C}.system.rewrite_data_files(table => 'bronze.actions_flux', "
                  f"options => map('min-input-files','2'))").show(truncate=False)
        spark.sql(f"REFRESH TABLE {flux}")
        print(f"fichiers avant : {a} | apres : {n()}")
    spark.stop()


if __name__ == "__main__":
    main()

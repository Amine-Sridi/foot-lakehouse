"""SILVER : donnees controlees, dedoublonnees, typees, avec des noms lisibles."""
from pyspark.sql import SparkSession, Window, functions as F

from commun import CATALOGUE as C, ajouter_points_attaque, nommer, titre

COLONNES = ["id_action", "id_match", "numero", "periode", "minute", "seconde", "ts_action", "equipe",
            "type_action", "joueur", "x", "y", "issue", "origine", "id_type", "points_attaque", "est_tir", "est_but"]


def bilan_qualite(bronze):
    return bronze.agg(
        F.count("*").alias("total"),
        (F.count("*") - F.countDistinct("id_action")).alias("doublons"),
        F.sum(F.col("id_action").isNull().cast("int")).alias("sans_identifiant"),
        F.sum(F.col("id_equipe").isNull().cast("int")).alias("sans_equipe"),
        F.sum(F.to_timestamp("chrono", "HH:mm:ss.SSS").isNull().cast("int")).alias("chrono_illisible"),
        F.sum(F.col("joueur").isNull().cast("int")).alias("sans_joueur"),
        F.sum(((F.col("x") < 0) | (F.col("x") > 120.5)).cast("int")).alias("hors_terrain"))


def vers_silver(bronze, equipes, types, matchs):
    """Le chronometre source repart a 0 a chaque periode : on reconstruit une vraie date-heure."""
    dedup = Window.partitionBy("id_action").orderBy("charge_le")
    valides = (bronze.where("id_action IS NOT NULL AND id_equipe IS NOT NULL")
               .withColumn("rang", F.row_number().over(dedup)).where("rang = 1").drop("rang", "charge_le"))
    s = F.split("chrono", ":")
    valides = (valides.withColumn("sec", s[0].cast("int") * 3600 + s[1].cast("int") * 60 + s[2].cast("double"))
               .where("sec IS NOT NULL"))

    avant = Window.partitionBy("id_match").orderBy("periode").rowsBetween(Window.unboundedPreceding, -1)
    pause = F.when(F.col("periode") == 1, 900).otherwise(300)
    decalages = (valides.groupBy("id_match", "periode").agg(F.max("sec").alias("duree"))
                 .withColumn("decalage", F.coalesce(F.sum(F.col("duree") + pause).over(avant), F.lit(0.0)))
                 .select("id_match", "periode", "decalage"))
    dates = (valides.join(decalages, ["id_match", "periode"])
             .join(F.broadcast(matchs.select("id_match", F.to_timestamp("coup_envoi").alias("debut"))), "id_match")
             .withColumn("ts_action", F.timestamp_millis(
                 (F.unix_millis("debut") + F.round((F.col("decalage") + F.col("sec")) * 1000)).cast("long"))))
    return ajouter_points_attaque(nommer(dates, equipes, types)).select(*COLONNES)


def main():
    spark = SparkSession.builder.appName("02_silver").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    b = {t: spark.table(f"{C}.bronze.{t}") for t in ("actions", "equipes", "types_action", "matchs")}

    titre("Bilan qualite de la couche Bronze")
    bilan_qualite(b["actions"]).show(truncate=False)

    silver = vers_silver(b["actions"], b["equipes"], b["types_action"], b["matchs"])
    # Partitionnement cache : Iceberg deduit le jour de ts_action, sans colonne artificielle.
    (silver.writeTo(f"{C}.silver.actions").using("iceberg")
     .partitionedBy(F.days("ts_action"), F.bucket(4, "id_match"))
     .tableProperty("format-version", "2").tableProperty("engine.hive.enabled", "true").createOrReplace())

    t = spark.table(f"{C}.silver.actions")
    titre("Reconciliation Bronze -> Silver")
    print(f"bronze : {b['actions'].count()} lignes | silver : {t.count()} lignes")
    titre("Extrait Silver")
    t.where("points_attaque > 0").select("ts_action", "equipe", "type_action", "joueur", "minute",
                                        "points_attaque").orderBy("ts_action").show(8, truncate=32)
    titre("Partitionnement cache : un filtre sur ts_action ne lit que le jour demande")
    plan = spark.sql(f"""EXPLAIN SELECT equipe, points_attaque FROM {C}.silver.actions
                  WHERE ts_action >= '2022-12-18 00:00:00'""").first()[0]
    print(next((l.strip()[:230] for l in plan.split("\n") if "BatchScan" in l), plan))
    total, lus = spark.sql(f"""SELECT COUNT(*), COUNT_IF(partition.ts_action_day >= DATE '2022-12-18')
                               FROM {C}.silver.actions.files""").first()
    print(f"fichiers de la table : {total} | fichiers des jours demandes : {lus}")
    spark.sql(f"SELECT COUNT(DISTINCT partition) AS partitions, COUNT(*) AS fichiers "
              f"FROM {C}.silver.actions.files").show()
    spark.stop()


if __name__ == "__main__":
    main()

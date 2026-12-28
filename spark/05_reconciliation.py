"""FERMETURE DE LA BOUCLE LAMBDA : le batch reprend l'archive du direct, corrige et verifie.

1. MERGE de bronze.actions_flux dans silver.actions (sans doublon)
2. Recalcul de Gold
3. Preuve : la vue temps reel (Cassandra) et la vue batch (Iceberg) donnent les memes chiffres
"""
import importlib
import json

from pyspark.sql import SparkSession, Window, functions as F

from commun import CATALOGUE as C, ajouter_points_attaque, nommer, titre

silver = importlib.import_module("02_silver")
gold = importlib.import_module("03_gold")
flux_direct = importlib.import_module("04_flux")


def preparer_flux(flux, equipes, types):
    une_seule = Window.partitionBy("id_action").orderBy("kafka_partition", "kafka_offset")
    unique = flux.withColumn("rang", F.row_number().over(une_seule)).where("rang = 1")
    return ajouter_points_attaque(nommer(unique, equipes, types)).select(*silver.COLONNES)


def comparer_vues(rapide, batch):
    """Une ligne par tranche dont les points different entre les deux vues (attendu : aucune)."""
    cle = ["id_match", "debut_tranche", "equipe"]
    return (rapide.select(*cle, F.col("points").alias("points_direct"))
            .join(batch.where("nb_actions > 0").select(*cle, F.col("points").alias("points_batch")), cle, "full")
            .where("NOT (points_direct <=> points_batch)"))


def main():
    spark = SparkSession.builder.appName("05_reconciliation").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    flux = spark.table(f"{C}.bronze.actions_flux")
    attendus = {json.loads(l)["id_action"] for l in open("/data/prepare/flux.jsonl", encoding="utf-8")}
    recus, distincts = flux.count(), flux.select("id_action").distinct().count()
    avant = spark.table(f"{C}.silver.actions").count()

    preparer_flux(flux, spark.table(f"{C}.bronze.equipes"),
                  spark.table(f"{C}.bronze.types_action")).createOrReplaceTempView("nouveautes")
    spark.sql(f"""MERGE INTO {C}.silver.actions s USING nouveautes n ON s.id_action = n.id_action
                  WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""")
    apres = spark.table(f"{C}.silver.actions").count()
    gold.recalculer(spark)
    flux_direct.publier_vues_batch(spark)

    titre("Aucune perte, aucun doublon")
    print(f"actions dans les 2 matchs     : {len(attendus)}")
    print(f"messages recus de Kafka       : {recus} (dont {recus - distincts} doublons simules)")
    print(f"actions distinctes archivees  : {distincts}")
    print(f"silver avant / apres le MERGE : {avant} / {apres} (+{apres - avant})")

    rapide = (spark.read.format("org.apache.spark.sql.cassandra")
              .options(keyspace="football", table="tranches_direct").load())
    ids = [r[0] for r in rapide.select("id_match").distinct().collect()]
    batch = spark.table(f"{C}.gold.tranches").where(F.col("id_match").isin(ids))
    ecarts = comparer_vues(rapide, batch)
    n = ecarts.count()
    titre("Vue temps reel (Cassandra) contre vue batch (Iceberg)")
    print(f"tranches comparees : {rapide.count()} | tranches differentes : {n}")
    if n:
        ecarts.show(truncate=False)
    ok = distincts == len(attendus) and n == 0
    print("RESULTAT :", "OK, les deux couches concordent" if ok else "ECART A EXAMINER")
    spark.stop()


if __name__ == "__main__":
    main()

"""TEMPS REEL : Kafka -> Spark Structured Streaming -> Cassandra (affichage) + Iceberg (archive).

Requete 1 : points par tranche de 5 minutes, comparaison a l'habitude, alertes  -> Cassandra
Requete 2 : fil des actions importantes et mesure de la latence                 -> Cassandra
Requete 3 : archivage brut de chaque message                                    -> Iceberg (Bronze)
"""
import argparse
import importlib
import time

from pyspark.sql import SparkSession, functions as F

from commun import (CATALOGUE as C, SCHEMA_FLUX, SEUIL_ALERTE, TIR, CSC_POUR,
                    ajouter_points_attaque, nommer, par_tranche)

KAFKA = "kafka-1:9092,kafka-2:9092,kafka-3:9092"
POINTS_REPRISE = "hdfs://namenode:9000/checkpoints"


def decoder(brut):
    return (brut.select(F.col("partition").alias("kafka_partition"), F.col("offset").alias("kafka_offset"),
                        F.from_json(F.col("value").cast("string"), SCHEMA_FLUX).alias("a"))
            .select("kafka_partition", "kafka_offset", "a.*")
            .withColumn("ts_action", F.to_timestamp("ts_action")))


def tranches_en_direct(actions):
    """Tolere les messages en retard (2 min de match) et ignore les messages recus deux fois."""
    return par_tranche(actions.withWatermark("ts_action", "2 minutes")
                       .dropDuplicatesWithinWatermark(["id_action"]))


def comparer(tranches, reference):
    """Ecart a l'habitude = (points - moyenne) / ecart-type."""
    return (tranches.join(F.broadcast(reference.select("equipe", "moyenne", "ecart_type")), "equipe", "left")
            .withColumn("ecart", F.round((F.col("points") - F.col("moyenne")) / F.col("ecart_type"), 2)))


def vers_cassandra(df, table):
    (df.write.format("org.apache.spark.sql.cassandra").options(keyspace="football", table=table)
     .mode("append").save())


def publier_vues_batch(spark):
    """Les resultats du batch sont copies dans Cassandra, a cote des vues temps reel."""
    equipes = spark.table(f"{C}.bronze.equipes")
    dom = equipes.select(F.col("id_equipe").alias("id_domicile"), F.col("nom").alias("domicile"))
    ext = equipes.select(F.col("id_equipe").alias("id_exterieur"), F.col("nom").alias("exterieur"))
    vers_cassandra(spark.table(f"{C}.bronze.matchs").where("lower(en_direct) = 'true'")
                   .join(dom, "id_domicile").join(ext, "id_exterieur")
                   .select("id_match", "domicile", "exterieur", "phase", "stade"), "matchs_direct")
    vers_cassandra(spark.table(f"{C}.gold.classement"), "classement_batch")
    vers_cassandra(spark.table(f"{C}.gold.stats_equipe"), "stats_equipe")


def preparer_archive(spark, flux, zero):
    """Cree la table d'archive ; avec --zero, remet le lakehouse dans son etat d'avant le direct."""
    table = f"{C}.bronze.actions_flux"
    if zero:
        spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
        directs = [r[0] for r in spark.table(f"{C}.bronze.matchs")
                   .where("lower(en_direct) = 'true'").select("id_match").collect()]
        ids = ", ".join(map(str, directs))
        if spark.table(f"{C}.silver.actions").where(f"id_match IN ({ids})").count():
            spark.sql(f"DELETE FROM {C}.silver.actions WHERE id_match IN ({ids})")
            importlib.import_module("03_gold").recalculer(spark)
    colonnes = ", ".join(f"{nom} {typ}" for nom, typ in flux.dtypes)
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {table} ({colonnes}) USING iceberg
                  TBLPROPERTIES ('format-version'='2', 'engine.hive.enabled'='true')""")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--inactivite", type=int, default=0,
                   help="arret automatique apres N secondes sans nouveau message (0 = jamais)")
    p.add_argument("--zero", action="store_true", help="efface les traces d'une demonstration precedente")
    args = p.parse_args()

    spark = SparkSession.builder.appName("04_flux").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", 4)

    brut = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", KAFKA)
            .option("subscribe", "actions-foot").option("startingOffsets", "earliest").load())
    flux = decoder(brut)
    archive = flux.withColumn("recu_le", F.current_timestamp())
    preparer_archive(spark, archive, args.zero)

    equipes = spark.table(f"{C}.bronze.equipes").cache()
    types = spark.table(f"{C}.bronze.types_action").cache()
    ref = spark.table(f"{C}.gold.reference_equipe").cache()

    publier_vues_batch(spark)

    actions = ajouter_points_attaque(nommer(flux, equipes, types))

    def ecrire_tranches(lot, _):
        lot = comparer(lot, ref).withColumn("maj", F.current_timestamp()).cache()
        vers_cassandra(lot, "tranches_direct")
        vers_cassandra(lot.where(F.col("ecart") >= SEUIL_ALERTE)
                       .select("id_match", "debut_tranche", "equipe", "minute", "points", "moyenne", "ecart"),
                       "alertes")
        lot.unpersist()

    def ecrire_fil(lot, numero_lot):
        lot = lot.cache()
        vers_cassandra(lot.where(F.col("id_type").isin(TIR, CSC_POUR))
                       .select("id_match", "numero", "minute", "equipe", "type_action", "joueur", "est_but"),
                       "fil_actions")
        mesure = (lot.agg(F.count("*").alias("messages"),
                          F.round(F.avg(F.unix_millis(F.current_timestamp()) / 1000 - F.col("ts_envoi")), 2)
                          .alias("latence_s"))
                  .where("messages > 0")
                  .withColumn("cle", F.lit("flux")).withColumn("lot", F.lit(numero_lot).cast("long"))
                  .withColumn("maj", F.current_timestamp()))
        vers_cassandra(mesure, "mesures_flux")
        lot.unpersist()

    q1 = (tranches_en_direct(actions).writeStream.queryName("tranches").outputMode("update")
          .foreachBatch(ecrire_tranches).trigger(processingTime="2 seconds")
          .option("checkpointLocation", f"{POINTS_REPRISE}/tranches").start())
    q2 = (actions.writeStream.queryName("fil").foreachBatch(ecrire_fil).trigger(processingTime="2 seconds")
          .option("checkpointLocation", f"{POINTS_REPRISE}/fil").start())
    q3 = (archive.writeStream.queryName("archive").format("iceberg").outputMode("append")
          .trigger(processingTime="10 seconds").option("checkpointLocation", f"{POINTS_REPRISE}/archive")
          .toTable(f"{C}.bronze.actions_flux"))
    print("FLUX PRET", flush=True)

    dernier, vus = time.time(), 0
    derniers_lots = {}
    while all(q.isActive for q in (q1, q2, q3)):
        time.sleep(2)
        for q in (q1, q2, q3):
            prog = q.lastProgress
            if prog and prog["numInputRows"] > 0 and derniers_lots.get(q.name) != prog["batchId"]:
                derniers_lots[q.name] = prog["batchId"]
                dernier = time.time()
                if q is q3:
                    vus += prog["numInputRows"]
                    print(f"[archive] lot {prog['batchId']} : +{prog['numInputRows']} messages "
                          f"(total {vus})", flush=True)
        if args.inactivite and vus and time.time() - dernier > args.inactivite:
            print("FLUX TERMINE (plus de nouveaux messages)", flush=True)
            break
    for q in (q1, q2, q3):
        if q.exception():
            raise RuntimeError(f"{q.name} : {q.exception()}")
        q.stop()
    spark.stop()


if __name__ == "__main__":
    main()

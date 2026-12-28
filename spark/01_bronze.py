"""BRONZE : on copie les donnees brutes dans des tables Iceberg, sans les corriger."""
from pyspark.sql import SparkSession, functions as F

from commun import CATALOGUE as C, titre

HDFS = "hdfs://namenode:9000/football"

# On ne declare que les champs utiles du JSON imbrique (~100 champs dans la source).
SCHEMA_BRUT = """
  id STRING, `index` INT, period INT, timestamp STRING, minute INT, second INT,
  type STRUCT<id:INT>, team STRUCT<id:INT>, player STRUCT<name:STRING>, location ARRAY<DOUBLE>, play_pattern STRUCT<name:STRING>,
  shot STRUCT<outcome:STRUCT<name:STRING>>, pass STRUCT<outcome:STRUCT<name:STRING>>
"""


def lire_actions(spark, chemin):
    return (spark.read.schema(SCHEMA_BRUT).option("multiLine", True).json(chemin)
            .select(F.col("id").alias("id_action"),
                    F.regexp_extract(F.input_file_name(), r"(\d+)\.json", 1).cast("int").alias("id_match"),
                    F.col("index").alias("numero"), F.col("period").alias("periode"),
                    F.col("timestamp").alias("chrono"), "minute", F.col("second").alias("seconde"),
                    F.col("team.id").alias("id_equipe"), F.col("type.id").alias("id_type"),
                    F.col("player.name").alias("joueur"),
                    F.col("location")[0].alias("x"), F.col("location")[1].alias("y"),
                    F.coalesce("shot.outcome.name", "pass.outcome.name").alias("issue"),
                    F.col("play_pattern.name").alias("origine"),
                    F.current_timestamp().alias("charge_le")))


def lire_sqoop(spark, table, schema):
    """Sqoop ecrit du texte separe par des tabulations."""
    return spark.read.schema(schema).option("sep", "\t").csv(f"{HDFS}/referentiel/{table}")


def ecrire(df, table):
    df.writeTo(f"{C}.bronze.{table}").using("iceberg") \
        .tableProperty("format-version", "2").tableProperty("engine.hive.enabled", "true").createOrReplace()


def main():
    spark = SparkSession.builder.appName("01_bronze").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    for base in ("bronze", "silver", "gold"):
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {C}.{base}")

    ecrire(lire_actions(spark, f"{HDFS}/historique/*.json"), "actions")
    ecrire(lire_sqoop(spark, "equipes", "id_equipe INT, nom STRING"), "equipes")
    ecrire(lire_sqoop(spark, "types_action", "id_type INT, nom STRING, explication STRING"), "types_action")
    ecrire(lire_sqoop(spark, "matchs", """id_match INT, coup_envoi STRING, phase STRING,
        id_domicile INT, id_exterieur INT, buts_domicile INT, buts_exterieur INT,
        stade STRING, en_direct STRING"""), "matchs")

    titre("Tables Bronze")
    for t in ("actions", "equipes", "types_action", "matchs"):
        print(f"bronze.{t:<14} {spark.table(f'{C}.bronze.{t}').count():>8} lignes")
    spark.table(f"{C}.bronze.actions").show(5, truncate=28)
    spark.stop()


if __name__ == "__main__":
    main()

"""Regles metier partagees par la couche batch ET la couche temps reel.

C'est le point sensible d'une architecture Lambda : si les deux couches calculent
l'indicateur differemment, leurs resultats ne sont pas comparables. Ici, une seule version.
"""
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, StringType, StructField, StructType)

CATALOGUE = "iceberg"
TRANCHE = "5 minutes"
SEUIL_ALERTE = 2.0          # nombre d'ecarts-types au-dessus de l'habitude

PASSE, TIR, CONDUITE, DRIBBLE, CSC_POUR = 30, 16, 43, 14, 25

SCHEMA_FLUX = StructType([
    StructField("id_action", StringType()), StructField("id_match", IntegerType()),
    StructField("numero", IntegerType()), StructField("periode", IntegerType()),
    StructField("minute", IntegerType()), StructField("seconde", IntegerType()),
    StructField("ts_action", StringType()), StructField("id_equipe", IntegerType()),
    StructField("id_type", IntegerType()), StructField("joueur", StringType()),
    StructField("x", DoubleType()), StructField("y", DoubleType()),
    StructField("issue", StringType()), StructField("origine", StringType()),
    StructField("ts_envoi", DoubleType()),
])


def ajouter_points_attaque(df):
    """Bareme volontairement simple, explicable en une phrase :
    but = 10 points, tir = 5 points, ballon joue pres du but adverse = 1 point.

    Le terrain mesure 120 unites de long ; le but adverse est toujours a x = 120.
    La periode 5 (seance de tirs au but) est hors jeu courant : 0 point.
    """
    but = ((F.col("id_type") == TIR) & (F.col("issue") == "Goal")) | (F.col("id_type") == CSC_POUR)
    pres_du_but = F.col("id_type").isin(PASSE, CONDUITE, DRIBBLE) & (F.col("x") >= 80)
    points = (F.when(F.col("periode") == 5, 0).when(but, 10)
              .when(F.col("id_type") == TIR, 5).when(pres_du_but, 1).otherwise(0))
    jeu = F.col("periode") < 5
    return (df.withColumn("points_attaque", F.coalesce(points, F.lit(0)))
            .withColumn("est_but", F.coalesce((but & jeu).cast("int"), F.lit(0)))
            .withColumn("est_tir", ((F.col("id_type") == TIR) & jeu).cast("int")))


def par_tranche(actions):
    """Total de points par equipe et par tranche de 5 minutes."""
    return (actions.groupBy(F.window("ts_action", TRANCHE).alias("f"), "id_match", "equipe")
            .agg(F.sum("points_attaque").alias("points"), F.sum("est_tir").alias("tirs"),
                 F.sum("est_but").alias("buts"), F.count("*").alias("nb_actions"),
                 F.max("minute").alias("minute"))
            .select("id_match", F.col("f.start").alias("debut_tranche"), "equipe",
                    "minute", "points", "tirs", "buts", "nb_actions"))


def nommer(actions, equipes, types):
    """Ajoute les noms francais (referentiel venu de PostgreSQL par Sqoop)."""
    return (actions
            .join(F.broadcast(equipes.select("id_equipe", F.col("nom").alias("equipe"))), "id_equipe")
            .join(F.broadcast(types.select("id_type", F.col("nom").alias("type_action"))), "id_type"))


def titre(texte):
    print(f"\n=== {texte} ===", flush=True)

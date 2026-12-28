"""GOLD : les tables qui repondent a la question metier."""
from pyspark.sql import SparkSession, functions as F

from commun import CATALOGUE as C, par_tranche, titre


def tranches_completes(actions):
    """Ajoute les tranches ou une equipe n'a rien fait (0 point) : sinon la moyenne serait trop haute."""
    mesures = par_tranche(actions)
    grille = (mesures.select("id_match", "debut_tranche").distinct()
              .join(actions.select("id_match", "equipe").distinct(), "id_match"))
    return (grille.join(mesures, ["id_match", "debut_tranche", "equipe"], "left")
            .fillna(0, ["points", "tirs", "buts", "nb_actions"]))


def reference(tranches):
    """L'habitude de chaque equipe : moyenne et ecart-type de ses points par tranche."""
    return (tranches.groupBy("equipe")
            .agg(F.countDistinct("id_match").alias("nb_matchs"), F.count("*").alias("nb_tranches"),
                 F.round(F.avg("points"), 3).alias("moyenne"),
                 F.round(F.stddev_samp("points"), 3).alias("ecart_type")))


def classement(tranches):
    return (tranches.groupBy("equipe")
            .agg(F.countDistinct("id_match").alias("nb_matchs"), F.sum("points").alias("points"),
                 F.sum("tirs").alias("tirs"), F.sum("buts").alias("buts"))
            .withColumn("points_par_match", F.round(F.col("points") / F.col("nb_matchs"), 1)))


def stats_equipe(actions, matchs, equipes):
    """BONUS : le portrait de chaque equipe. Ses resultats, QUAND elle attaque et COMMENT.

    Quand   : part des points d'attaque par quart d'heure (les arrets de jeu restent dans leur periode).
    Par ou  : gauche, centre ou droite du terrain (largeur 80, coupee en trois).
    Comment : situation d'ou viennent les tirs.
    """
    pc = lambda cond, total: F.round(100 * F.sum(F.when(cond, 1).otherwise(0)) / total, 1)
    a = actions.where("periode < 5")
    quart = (F.when(F.col("periode") >= 3, 6).when(F.col("periode") == 2, F.least(F.floor(F.col("minute") / 15), F.lit(5)))
             .otherwise(F.least(F.floor(F.col("minute") / 15), F.lit(2))))
    tous = F.sum("points_attaque")
    pres = (F.col("points_attaque") == 1) & F.col("y").isNotNull()
    nb_pres = F.sum(F.when(pres, 1))
    tir, passe = F.col("est_tir") == 1, F.col("id_type") == 30
    arrete = F.col("origine").isin("From Corner", "From Free Kick")
    contre, autre = F.col("origine") == "From Counter", F.col("origine") == "Other"
    style = a.withColumn("quart", quart).groupBy("equipe").agg(
        F.sum("points_attaque").alias("points_attaque"), F.sum("est_tir").alias("tirs"),
        F.sum((tir & F.col("issue").isin("Goal", "Saved", "Saved to Post")).cast("int")).alias("tirs_cadres"),
        F.sum(passe.cast("int")).alias("passes"),
        pc(passe & F.col("issue").isNull(), F.sum(passe.cast("int"))).alias("passes_reussies_pct"),
        *[F.round(100 * F.sum(F.when(F.col("quart") == q, F.col("points_attaque")).otherwise(0)) / tous, 1)
          .alias(f"quand_{q}") for q in range(7)],
        pc(pres & (F.col("y") < 80 / 3), nb_pres).alias("gauche_pct"),
        pc(pres & (F.col("y") >= 80 / 3) & (F.col("y") <= 160 / 3), nb_pres).alias("centre_pct"),
        pc(pres & (F.col("y") > 160 / 3), nb_pres).alias("droite_pct"),
        pc(tir & arrete, F.sum("est_tir")).alias("tirs_arretes_pct"),
        pc(tir & contre, F.sum("est_tir")).alias("tirs_contre_pct"),
        pc(tir & autre, F.sum("est_tir")).alias("tirs_penalty_pct"),
        pc(tir & ~arrete & ~contre & ~autre, F.sum("est_tir")).alias("tirs_jeu_pct"))
    joues = matchs.join(actions.select("id_match").distinct(), "id_match")
    cote = lambda eq, p, c: joues.select("id_match", F.col(eq).alias("id_equipe"), F.col(p).alias("pour"), F.col(c).alias("contre"))
    resultats = (cote("id_domicile", "buts_domicile", "buts_exterieur")
                 .unionByName(cote("id_exterieur", "buts_exterieur", "buts_domicile"))
                 .join(equipes.select("id_equipe", F.col("nom").alias("equipe")), "id_equipe").groupBy("equipe")
                 .agg(F.count("*").alias("matchs"), F.sum((F.col("pour") > F.col("contre")).cast("int")).alias("victoires"),
                      F.sum((F.col("pour") == F.col("contre")).cast("int")).alias("nuls"),
                      F.sum((F.col("pour") < F.col("contre")).cast("int")).alias("defaites"),
                      F.sum("pour").alias("buts_pour"), F.sum("contre").alias("buts_contre")))
    return (resultats.join(style, "equipe")
            .withColumn("points_par_match", F.round(F.col("points_attaque") / F.col("matchs"), 1)))


def controle_indice(actions):
    """L'indice a-t-il un sens ? Pour chaque but, on regarde qui attaquait le plus AVANT.

    Fenetre : de 5 minutes a 30 secondes avant le but. On exclut les 30 dernieres secondes,
    sinon l'action qui mene au but gonflerait le resultat.
    """
    buts = (actions.where("est_but = 1")
            .select(F.col("id_action").alias("but"), "id_match", "periode",
                    F.col("equipe").alias("buteur"), F.col("ts_action").alias("ts_but")))
    avant = (actions.where("points_attaque > 0").join(F.broadcast(buts), ["id_match", "periode"])
             .where("ts_action >= ts_but - INTERVAL 5 MINUTES AND ts_action < ts_but - INTERVAL 30 SECONDS")
             .groupBy("but")
             .agg(F.sum(F.when(F.col("equipe") == F.col("buteur"), F.col("points_attaque")).otherwise(0)).alias("pour"),
                  F.sum(F.when(F.col("equipe") != F.col("buteur"), F.col("points_attaque")).otherwise(0)).alias("contre"))
             .where("pour <> contre"))
    return avant.agg(F.count("*").alias("buts_observes"),
                     F.sum((F.col("pour") > F.col("contre")).cast("int")).alias("equipe_dominante_a_marque"))


def ecrire(df, table):
    df.writeTo(f"{C}.gold.{table}").using("iceberg").tableProperty("format-version", "2") \
        .tableProperty("engine.hive.enabled", "true").createOrReplace()


def recalculer(spark):
    """Recalcul complet de Gold a partir de Silver (aussi appele apres le direct)."""
    ecrire(tranches_completes(spark.table(f"{C}.silver.actions")), "tranches")
    t = spark.table(f"{C}.gold.tranches")
    ecrire(reference(t), "reference_equipe")
    ecrire(classement(t), "classement")
    ecrire(stats_equipe(spark.table(f"{C}.silver.actions"), spark.table(f"{C}.bronze.matchs"),
                        spark.table(f"{C}.bronze.equipes")), "stats_equipe")


def main():
    spark = SparkSession.builder.appName("03_gold").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    recalculer(spark)
    titre("Equipes qui attaquent le plus (points d attaque par match)")
    spark.table(f"{C}.gold.classement").orderBy(F.desc("points_par_match")).show(8, truncate=False)
    titre("Habitude des 4 equipes du direct")
    spark.table(f"{C}.gold.reference_equipe").where(
        F.col("equipe").isin("Tunisie", "France", "Australie", "Danemark")).show(truncate=False)
    titre("Bonus : portrait des finalistes")
    spark.table(f"{C}.gold.stats_equipe").where("equipe IN ('Argentine', 'France')").show(vertical=True, truncate=False)
    titre("Controle de l'indice")
    controle_indice(spark.table(f"{C}.silver.actions")).show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()

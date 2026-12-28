"""Verifie les regles metier sans cluster (Spark local, tables en memoire).
   Lancement : python -m pytest -q tests   (pip install pyspark==3.5.3 pytest)"""
import importlib, json, os, pathlib, sys
os.environ["PYSPARK_PYTHON"] = sys.executable
import pytest
R = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(R / "spark"))
from pyspark.sql import SparkSession, functions as F
import commun
b, s, g, f, r = (importlib.import_module(m) for m in ("01_bronze", "02_silver", "03_gold", "04_flux", "05_reconciliation"))
P = R / "data" / "prepare"

@pytest.fixture(scope="session")
def e(tmp_path_factory):
    sp = (SparkSession.builder.master("local[2]").config("spark.driver.memory", "3g")
          .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", 4)
          .config("spark.ui.enabled", False).getOrCreate())
    sp.sparkContext.setLogLevel("ERROR")
    lire = lambda n, sch: sp.read.schema(sch).option("header", True).csv(str(P / n))
    d = dict(sp=sp, eq=lire("equipes.csv", "id_equipe INT, nom STRING"),
             ty=lire("types_action.csv", "id_type INT, nom STRING, explication STRING"),
             ma=lire("matchs.csv", "id_match INT, coup_envoi STRING, phase STRING, id_domicile INT, id_exterieur INT, buts_domicile INT, buts_exterieur INT, stade STRING, en_direct STRING"))
    d["bronze"] = b.lire_actions(sp, str(R / "data/brut/historique/*.json")).cache()
    d["silver"] = s.vers_silver(d["bronze"], d["eq"], d["ty"], d["ma"]).cache()
    d["tr"] = g.tranches_completes(d["silver"]).cache()
    d["dir"] = r.preparer_flux(sp.read.schema(commun.SCHEMA_FLUX).json(str(P / "flux.jsonl"))
        .withColumn("ts_action", F.to_timestamp("ts_action")).withColumn("kafka_partition", F.lit(0)).withColumn("kafka_offset", F.col("numero")), d["eq"], d["ty"]).cache()
    return d

def test_bronze_silver(e):
    s.bilan_qualite(e["bronze"]).show()
    assert e["bronze"].count() == e["silver"].count() == 227479

def test_dates_identiques_a_la_preparation(e):
    """Spark et le script de preparation doivent reconstruire la meme date-heure."""
    tsv = e["sp"].read.option("sep", "\t").csv(str(P / "actions.tsv"))
    x = tsv.groupBy("_c0", "_c1", "_c2").count()
    y = e["silver"].groupBy(F.date_format("ts_action", "yyyy-MM-dd").alias("_c0"), F.date_format("ts_action", "HH:mm:ss").alias("_c1"), F.col("id_match").cast("string").alias("_c2")).count()
    assert x.exceptAll(y).count() == 0

def test_buts_officiels(e):
    """Les buts calcules = le score officiel, pour chaque match (historique et direct)."""
    calc = e["silver"].unionByName(e["dir"]).groupBy("id_match", "equipe").agg(F.sum("est_but").alias("n"))
    m = e["ma"]
    off = m.select("id_match", F.col("id_domicile").alias("id_equipe"), F.col("buts_domicile").alias("o")).union(
        m.select("id_match", "id_exterieur", "buts_exterieur")).join(e["eq"], "id_equipe")
    j = off.join(calc, (off.id_match == calc.id_match) & (off.nom == calc.equipe)).where("o <> n")
    j.show(); assert j.count() == 0

def test_gold(e):
    g.classement(e["tr"]).orderBy(F.desc("points_par_match")).show(8, False)
    g.reference(e["tr"]).where("equipe in ('Tunisie','France','Australie','Danemark')").show()
    g.controle_indice(e["silver"]).show()

def test_stats_equipe(e):
    """64 matchs : 172 buts officiels, parts qui font 100 %, 32 equipes."""
    ens = e["silver"].unionByName(e["dir"])
    st = [r.asDict() for r in g.stats_equipe(ens, e["ma"], e["eq"]).collect()]
    assert len(st) == 32 and sum(r["buts_pour"] for r in st) == 172 and sum(r["matchs"] for r in st) == 128
    for r in st:
        assert abs(sum(r[f"quand_{q}"] for q in range(7)) - 100) < 1
        assert abs(r["gauche_pct"] + r["centre_pct"] + r["droite_pct"] - 100) < 1
        assert abs(sum(r[k] for k in ("tirs_jeu_pct", "tirs_arretes_pct", "tirs_contre_pct", "tirs_penalty_pct")) - 100) < 1
    json.dump(st, open("/tmp/stats.json", "w"))

def test_flux_egal_batch(e, tmp_path):
    """Rejoue le direct en streaming (avec doublons et retards) : meme resultat que le batch."""
    sp = e["sp"]; src = tmp_path / "src"; src.mkdir()
    sys.path.insert(0, str(R / "kafka")); from producteur import perturber
    lignes = [json.loads(l) for l in open(P / "flux.jsonl", encoding="utf-8")]
    msgs = list(perturber(lignes, 0.02, 0.01, 7)); assert len(msgs) > len(lignes)
    for i in range(0, len(msgs), 600):
        (src / f"{i:06d}.json").write_text("\n".join(json.dumps(dict(m, ts_envoi=0.0)) for m in msgs[i:i+600]), encoding="utf-8")
    fl = (sp.readStream.schema(commun.SCHEMA_FLUX).option("maxFilesPerTrigger", 1).json(str(src)).withColumn("ts_action", F.to_timestamp("ts_action")))
    vue = {}
    def lot(df, n):
        for x in f.comparer(df, g.reference(e["tr"])).collect(): vue[(x.id_match, x.debut_tranche, x.equipe)] = x
    q = (f.tranches_en_direct(commun.ajouter_points_attaque(commun.nommer(fl, e["eq"], e["ty"]))).writeStream.outputMode("update")
         .foreachBatch(lot).option("checkpointLocation", str(tmp_path / "ck")).trigger(availableNow=True).start()); q.awaitTermination()
    rapide = sp.createDataFrame([(*k, int(v.points)) for k, v in vue.items()], "id_match INT, debut_tranche TIMESTAMP, equipe STRING, points BIGINT")
    ec = r.comparer_vues(rapide, g.tranches_completes(e["dir"])); ec.show()
    for v in sorted(vue.values(), key=lambda v: v.debut_tranche):
        if v.ecart and v.ecart >= 2: print("ALERTE", v.minute, v.equipe, v.points, v.moyenne, v.ecart)
    assert ec.count() == 0 and len(vue) > 60
    json.dump([dict(v.asDict(), debut_tranche=str(v.debut_tranche)) for v in vue.values()], open("/tmp/vue.json", "w"))

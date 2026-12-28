#!/usr/bin/env python3
"""Demonstration guidee : chaque etape lance une brique, verifie son resultat et garde la preuve.

  python demo.py                 liste les etapes
  python demo.py tout            tout, dans l'ordre
  python demo.py direct          une seule etape
  python demo.py depuis silver   reprend a partir d'une etape
  python demo.py arreter         arrete les conteneurs (les donnees sont conservees)
  python demo.py nettoyer        supprime conteneurs ET donnees Docker du projet

Les sorties completes sont dans preuves/, le resume dans preuves/BILAN.md.
Aucune bibliotheque a installer : Python 3.8+ et Docker suffisent.
"""
import datetime as dt
import json
import pathlib
import re
import subprocess
import sys
import threading
import time

ICI = pathlib.Path(__file__).resolve().parent
PREUVES = ICI / "preuves"
RESULTATS = PREUVES / "resultats.json"
BATCH = ["namenode", "datanode", "resourcemanager", "nodemanager", "historyserver", "postgres", "sqoop",
         "hive-metastore", "hive-server", "spark-master", "spark-worker-1", "spark-worker-2", "outils"]
LIBERER = ["resourcemanager", "nodemanager", "historyserver", "hive-server", "hive-metastore", "sqoop",
           "spark-worker-2"]
KAFKA = "/opt/kafka/bin"
BOOT = "--bootstrap-server kafka-1:9092"
SUBMIT = "/opt/spark/bin/spark-submit"
for flux in (sys.stdout, sys.stderr):
    if hasattr(flux, "reconfigure"):
        flux.reconfigure(encoding="utf-8", errors="replace")


class Echec(Exception):
    pass


class Preuve:
    """Execute des commandes, les affiche et les enregistre avec leur sortie."""

    def __init__(self, fichier):
        PREUVES.mkdir(exist_ok=True)
        self.f = open(PREUVES / fichier, "w", encoding="utf-8", newline="\n")
        self.verrou = threading.Lock()
        self.texte = ""

    def ecrire(self, t):
        with self.verrou:
            self.texte += t
            self.f.write(t)
            self.f.flush()
            print(t, end="", flush=True)

    def lancer(self, args, tolerer=False, attendre=True, muet=False):
        self.ecrire("\n$ " + " ".join(f'"{a}"' if " " in a else a for a in args) + "\n")
        p = subprocess.Popen(args, cwd=ICI, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                             stderr=subprocess.STDOUT, text=True, encoding="utf-8", errors="replace")

        def lire():
            for ligne in p.stdout:
                if not muet and not BRUIT.search(ligne):
                    self.ecrire(ligne)
        fil = threading.Thread(target=lire, daemon=True)
        fil.start()
        if not attendre:
            return p, fil
        p.wait()
        fil.join()
        if p.returncode and not tolerer:
            raise Echec(f"la commande s'est arretee avec le code {p.returncode}")
        return p.returncode

    def dans(self, service, commande, **k):
        return self.lancer(["docker", "compose", "exec", "-T", service, "bash", "-c", commande], **k)

    def compose(self, *args, **k):
        return self.lancer(["docker", "compose", *args], **k)


# Lignes techniques sans interet pour la lecture des preuves
BRUIT = re.compile(r"^\s*$|^#\d+ |^\s?[0-9a-f]{12} |^ Image .* Pull|version-hint\.text|\x1b\[|^(Map|Reducer) \d+ \.|^\d\d/\d\d/\d\d \S+ INFO |^\s+at |^\s+\.\.\. \d+ more|SLF4J|WARN |Picked up|log4j|HADOOP_CLASSPATH|Warning: /opt/sqoop|Please set \$|"
                   r"INFO (conf|client|input|mapreduce\.JobSub|impl|sasl|util|metastore|codegen|orm|manager|tool)")


def attendre(description, test, limite=300):
    print(f"... attente : {description}", flush=True)
    fin = time.time() + limite
    while time.time() < fin:
        if test():
            return
        time.sleep(4)
    raise Echec(f"delai depasse : {description}")


def silencieux(*args):
    return subprocess.run(args, cwd=ICI, stdin=subprocess.DEVNULL, capture_output=True, text=True,
                          encoding="utf-8", errors="replace")


def sain(service):
    ident = silencieux("docker", "compose", "ps", "-q", service).stdout.strip()
    return bool(ident) and silencieux(
        "docker", "inspect", "-f", "{{.State.Health.Status}}", ident).stdout.strip() == "healthy"


def hdfs_pret():
    r = silencieux("docker", "compose", "exec", "-T", "namenode", "bash", "-c",
                   "hdfs dfsadmin -safemode get; hdfs dfsadmin -report")
    return "Safe mode is OFF" in r.stdout and "Live datanodes (1)" in r.stdout


# ----------------------------------------------------------------- etapes

def verifier(p):
    p.lancer(["docker", "version", "--format", "Docker {{.Server.Version}}"])
    p.lancer(["docker", "compose", "version"])
    r = silencieux("docker", "info", "--format", "{{.MemTotal}} {{.NCPU}}").stdout.split()
    go = int(r[0]) / 2**30
    p.ecrire(f"Memoire donnee a Docker : {go:.1f} Go | processeurs : {r[1]}\n")
    if go < 7:
        p.ecrire("ATTENTION : moins de 7 Go. Augmentez la memoire (Docker Desktop, ou .wslconfig sous Windows).\n")
    p.ecrire("VERIFICATION TERMINEE\n")


def demarrer(p):
    p.compose("build")
    p.compose("up", "-d", *BATCH)
    attendre("HDFS pret", hdfs_pret)
    attendre("HiveServer2 pret (1 a 3 minutes la premiere fois)", lambda: sain("hive-server"), 480)
    p.compose("ps", "--format", "table {{.Service}}\t{{.Image}}\t{{.Status}}")
    p.compose("images")


def donnees(p):
    p.dans("outils", "python /scripts/telecharger_donnees.py && python /scripts/preparer_donnees.py "
                     "&& du -sh /data/brut/historique /data/prepare/*")


def hdfs(p):
    p.dans("namenode", "hdfs dfs -mkdir -p /football/texte && hdfs dfs -put -f /data/brut/historique /football/ "
                       "&& hdfs dfs -put -f /data/prepare/actions.tsv /football/texte/")
    p.dans("namenode", "hdfs dfs -du -s -h /football/historique /football/texte; hdfs dfs -count /football/historique; "
                       "hdfs dfs -ls /football/historique | head -5")
    p.dans("namenode", "hdfs dfs -tail /football/texte/actions.tsv | tail -4")
    p.dans("namenode", "hdfs fsck /football 2>/dev/null | grep -E 'Status|Total (size|files|blocks)|replication'")


def mapreduce(p):
    p.dans("namenode", "rm -rf /tmp/mr && mkdir -p /tmp/mr && cd /tmp/mr && "
                       "$JAVA_HOME/bin/javac -encoding UTF-8 -cp $(hadoop classpath) -d . /mapreduce/src/*.java && "
                       "$JAVA_HOME/bin/jar cf /tmp/foot.jar *.class && ls -l /tmp/foot.jar")
    for classe, sortie in (("TypeActionPlusFrequent", "types"), ("EquipeAvecPlusDeTirs", "tirs")):
        p.dans("namenode", f"hdfs dfs -rm -r -f -skipTrash /football/mr_{sortie}; "
                           f"hadoop jar /tmp/foot.jar {classe} /football/texte /football/mr_{sortie}")
        p.dans("namenode", f"hdfs dfs -cat /football/mr_{sortie}/part-r-00000")
    p.dans("resourcemanager", "yarn application -list -appStates FINISHED 2>/dev/null")


def postgres(p):
    p.dans("postgres", "psql -q -U postgres -d football -v ON_ERROR_STOP=1 -f /sql/01_schema.sql")


def sqoop(p):
    for table, options in (("equipes", "-m 1"), ("types_action", "-m 1"),
                           ("matchs", "-m 2 --split-by id_match")):
        p.dans("sqoop", "cd /tmp && sqoop import --connect jdbc:postgresql://postgres:5432/football "
                        f"--username postgres --password passw0rd --table {table} {options} "
                        "--fields-terminated-by '\\t' --delete-target-dir "
                        f"--target-dir /football/referentiel/{table}")
    p.dans("namenode", "hdfs dfs -ls /football/referentiel/matchs; "
                       "hdfs dfs -cat '/football/referentiel/matchs/part-*' | tail -3; "
                       "hdfs dfs -cat '/football/referentiel/equipes/part-*' | wc -l")


def beeline(p, fichier):
    p.dans("hive-server", "/opt/hive/bin/beeline -u jdbc:hive2://localhost:10000/ -n hive --showHeader=true "
                          f"--outputformat=table -f /hql/{fichier} 2>&1 | grep -vE '^(INFO|DEBUG)'; exit ${{PIPESTATUS[0]}}")


def hive(p):
    beeline(p, "demo_hive.hql")
    base = "/user/hive/warehouse/demo_hive.db"
    p.dans("namenode", f"echo 'Taille du texte, puis de Parquet et ORC :'; hdfs dfs -du -s -h /football/texte "
                       f"{base}/actions_parquet {base}/actions_orc; echo 'Un dossier par jour :'; "
                       f"hdfs dfs -ls {base}/actions_par_jour | head -4; echo 'Fichiers Iceberg :'; "
                       f"hdfs dfs -ls -R {base}/essai_iceberg")


def bronze(p):
    p.dans("spark-master", f"{SUBMIT} /opt/projet/01_bronze.py")


def silver(p):
    p.dans("spark-master", f"{SUBMIT} /opt/projet/02_silver.py")


def gold(p):
    p.dans("spark-master", f"{SUBMIT} /opt/projet/03_gold.py")


def deux_moteurs(p):
    p.compose("up", "-d", "hive-server")
    attendre("HiveServer2 pret", lambda: sain("hive-server"), 400)
    beeline(p, "verifier_lakehouse.hql")


def quorum_pret():
    r = silencieux("docker", "compose", "exec", "-T", "kafka-1", "bash", "-c",
                   f"{KAFKA}/kafka-broker-api-versions.sh {BOOT} | grep -c 'id: '")
    return r.stdout.strip() == "3"


def creer_topic(p):
    p.dans("kafka-1", f"{KAFKA}/kafka-topics.sh {BOOT} --delete --if-exists --topic actions-foot; sleep 4; "
                      f"{KAFKA}/kafka-topics.sh {BOOT} --create --topic actions-foot --partitions 3 "
                      "--replication-factor 3 --config min.insync.replicas=2")


def kafka(p):
    # YARN, Hive et Sqoop ont fini leur travail : on libere leur memoire avant le temps reel
    p.compose("stop", *LIBERER)
    p.compose("up", "-d", "kafka-1", "kafka-2", "kafka-3", "cassandra", "outils")
    attendre("les 3 noeuds Kafka", quorum_pret)
    p.dans("kafka-1", f"{KAFKA}/kafka-metadata-quorum.sh {BOOT} describe --status")
    creer_topic(p)
    decrire = f"{KAFKA}/kafka-topics.sh {BOOT} --describe --topic actions-foot"
    p.dans("kafka-1", decrire)
    p.ecrire("\n--- PANNE SIMULEE : on arrete kafka-3 ---\n")
    p.compose("stop", "kafka-3")
    time.sleep(8)
    p.dans("kafka-1", decrire)
    p.ecrire("\n--- RETOUR de kafka-3 : il rattrape son retard et revient dans l'ISR ---\n")
    p.compose("start", "kafka-3")
    attendre("retour de kafka-3", quorum_pret)
    time.sleep(8)
    p.dans("kafka-1", decrire)


def cassandra(p):
    attendre("Cassandra prete (1 a 2 minutes)", lambda: sain("cassandra"), 400)
    p.dans("cassandra", "cqlsh -f /cql/schema.cql && cqlsh -e 'DESCRIBE TABLES' -k football && "
                        "cqlsh -e 'DESCRIBE TABLE football.tranches_direct' | head -20")


def enregistrer(stop):
    """Garde chaque etat recu par le tableau de bord pendant le direct (sert a la video)."""
    import urllib.request
    debut, dernier = time.time(), None
    with open(PREUVES / "etats_du_direct.jsonl", "w", encoding="utf-8", newline="\n") as f:
        while not stop.is_set():
            try:
                etat = urllib.request.urlopen("http://localhost:3000/etat", timeout=3).read().decode("utf-8")
                if etat != dernier:
                    dernier = etat
                    f.write(json.dumps({"t": round(time.time() - debut, 2), "etat": json.loads(etat)},
                                       ensure_ascii=False) + "\n")
            except OSError:
                pass
            time.sleep(0.4)
        try:
            stats = urllib.request.urlopen("http://localhost:3000/stats", timeout=3).read()
            (PREUVES / "stats_equipes.json").write_bytes(stats)
        except OSError:
            pass


def direct(p):
    # Liste complete : cette etape peut ainsi etre rejouee seule, meme apres un arret du PC
    p.compose("up", "-d", "namenode", "datanode", "spark-master", "spark-worker-1", "outils",
              "kafka-1", "kafka-2", "kafka-3", "cassandra", "dashboard")
    attendre("HDFS, Kafka et Cassandra", lambda: hdfs_pret() and sain("cassandra") and quorum_pret(), 400)
    creer_topic(p)
    p.dans("cassandra", "; ".join(f"cqlsh -e 'TRUNCATE football.{t}'" for t in
                                  ("tranches_direct", "alertes", "fil_actions", "mesures_flux")))
    p.dans("namenode", "hdfs dfs -rm -r -f -skipTrash /checkpoints")
    flux, fil = p.dans("spark-master", f"{SUBMIT} --total-executor-cores 2 --executor-memory 900m --driver-memory 900m /opt/projet/04_flux.py --zero --inactivite 45", attendre=False)
    attendre("Spark Streaming pret", lambda: "FLUX PRET" in p.texte or flux.poll() is not None, 400)
    if flux.poll() is not None:
        raise Echec("le job Spark Streaming s'est arrete")
    p.ecrire("\n>>> OUVREZ http://localhost:3000 : les matchs commencent <<<\n"
             ">>> Bonus, les 32 equipes : http://localhost:3000/equipes <<<\n")
    time.sleep(5)
    stop = threading.Event()
    magneto = threading.Thread(target=enregistrer, args=(stop,), daemon=True)
    magneto.start()
    prod, fil2 = p.dans("outils", "python /kafka/producteur.py --vitesse 60", attendre=False)
    lecture = ("cqlsh -k football -e \"SELECT minute, equipe, points, moyenne, ecart FROM tranches_direct "
               "WHERE id_match = 3857275 ORDER BY debut_tranche DESC LIMIT 4\"")
    for _ in range(3):                      # trois lectures pendant le match : les chiffres changent
        time.sleep(30)
        p.dans("cassandra", lecture, tolerer=True)
    prod.wait(); fil2.join()
    flux.wait(); fil.join()
    stop.set(); magneto.join(10)
    if prod.returncode or flux.returncode:
        raise Echec("le producteur ou le job Spark a echoue")
    p.dans("cassandra", "cqlsh -k football -e 'SELECT minute, equipe, points, moyenne, ecart FROM alertes; "
                        "SELECT minute, equipe, joueur FROM fil_actions WHERE est_but = 1 ALLOW FILTERING; "
                        "SELECT SUM(messages) AS messages, AVG(latence_s) AS latence_moyenne_s, "
                        "MAX(latence_s) AS latence_max_s FROM mesures_flux'")


def groupes(p):
    a = p.dans("outils", "python /kafka/consommateur.py --nom A --secondes 25", attendre=False)
    time.sleep(1)
    b = p.dans("outils", "python /kafka/consommateur.py --nom B --secondes 25", attendre=False)
    for proc, fil in (a, b):
        proc.wait(); fil.join()
    p.dans("kafka-1", f"{KAFKA}/kafka-consumer-groups.sh {BOOT} --describe --group g-demo")


def reconciliation(p):
    p.dans("spark-master", f"{SUBMIT} /opt/projet/05_reconciliation.py")


def iceberg(p):
    p.dans("spark-master", f"{SUBMIT} /opt/projet/06_demo_iceberg.py")


# nom, technologie, ce que l'etape prouve, fonction, texte attendu dans la sortie
ETAPES = [
    ("verifier", "Docker", "Docker est pret", verifier, r"VERIFICATION TERMINEE"),
    ("demarrer", "Docker Compose", "Le cluster batch demarre", demarrer, r"hive-server.*healthy"),
    ("donnees", "Python", "Les donnees brutes depassent 100 Mo", donnees, r"volume brut : 1\d\d\.\d Mo"),
    ("hdfs", "HDFS (TP1)", "Les fichiers sont stockes et sains sur HDFS", hdfs, r"Status: HEALTHY"),
    ("mapreduce", "MapReduce + YARN (TP1)", "Deux programmes Java tournent sur YARN", mapreduce,
     r"MAXIMUM : Passe\s+66428[\s\S]*MAXIMUM : Argentine\s+110[\s\S]*SUCCEEDED"),
    ("postgres", "PostgreSQL (TP2)", "Le referentiel est charge", postgres, r"matchs\s+\|\s+64"),
    ("sqoop", "Sqoop (TP2)", "PostgreSQL est importe dans HDFS", sqoop, r"Retrieved 64 records"),
    ("hive", "Hive (TP2)", "Formats, partitions, buckets, CBO, table Iceberg", hive, r"227479[\s\S]*second commit"),
    ("bronze", "Spark + Iceberg (TP2-3)", "Couche Bronze", bronze, r"bronze\.actions\s+227479"),
    ("silver", "Spark + Iceberg (TP2-3)", "Couche Silver : qualite et partitionnement cache", silver,
     r"silver : 227479"),
    ("gold", "Spark + Iceberg (TP2-3)", "Couche Gold : reponse metier et portrait des 32 equipes", gold, r"\|160\s+\|102"),
    ("deux_moteurs", "Hive + Iceberg (TP3)", "Hive relit les tables ecrites par Spark", deux_moteurs, r"227479"),
    ("kafka", "Kafka KRaft (TP3)", "3 noeuds, replication, panne d'un noeud", kafka, r"Isr: \d,\d\s[\s\S]*Isr: \d,\d,\d"),
    ("cassandra", "Cassandra (TP4)", "Tables orientees requetes", cassandra, r"PRIMARY KEY"),
    ("direct", "Kafka -> Spark Streaming -> Cassandra (TP3-4)", "Deux matchs en direct, alertes, tableau de bord",
     direct, r"FLUX TERMINE[\s\S]*Khazri"),
    ("groupes", "Consommateurs Kafka (TP3)", "Partage des partitions dans un groupe", groupes, r"g-demo"),
    ("reconciliation", "Architecture Lambda (TP4)", "Vue temps reel = vue batch", reconciliation, r"RESULTAT : OK"),
    ("iceberg", "Iceberg (TP2-3)", "Time travel, evolution, rollback, compaction", iceberg,
     r"apres le retour en arriere[\s\S]*Compaction"),
]


def bilan():
    r = json.loads(RESULTATS.read_text(encoding="utf-8")) if RESULTATS.exists() else {}
    lignes = ["# Bilan des preuves", "", "Genere par `demo.py` : les commandes et leurs sorties, sans les lignes de telechargement et de progression.", "",
              "| Etape | Technologie | Ce que cela prouve | Resultat | Duree | Preuve |", "|---|---|---|---|---|---|"]
    for i, (nom, techno, quoi, _, _) in enumerate(ETAPES, 1):
        x = r.get(nom)
        lignes.append(f"| {i}. {nom} | {techno} | {quoi} | {x['statut'] if x else 'pas encore lance'} | "
                      f"{str(x['duree']) + ' s' if x else '-'} | "
                      f"{'[' + x['fichier'] + '](' + x['fichier'] + ')' if x else '-'} |")
    (PREUVES / "BILAN.md").write_text("\n".join(lignes) + "\n", encoding="utf-8")


def journaux(p, nom):
    """En cas d'echec : etat des conteneurs et derniers messages de chaque service."""
    r = silencieux("docker", "compose", "ps", "-a").stdout + "\n"
    r += silencieux("docker", "compose", "logs", "--no-color", "--tail", "60").stdout
    (PREUVES / f"journal_{nom}.txt").write_text(r, encoding="utf-8")


def executer(etape):
    i = [e[0] for e in ETAPES].index(etape[0]) + 1
    nom, techno, quoi, fonction, attendu = etape
    fichier = f"{i:02d}_{nom}.txt"
    p = Preuve(fichier)
    debut = time.time()
    p.ecrire(f"{'=' * 78}\nETAPE {i}/{len(ETAPES)} : {nom} - {techno}\n{quoi}\n"
             f"{dt.datetime.now():%d/%m/%Y %H:%M:%S}\n{'=' * 78}\n")
    try:
        fonction(p)
        ok = re.search(attendu, p.texte) is not None
        raison = "" if ok else "le resultat attendu n'apparait pas dans la sortie"
    except Echec as e:
        ok, raison = False, str(e)
    duree = round(time.time() - debut)
    p.ecrire(f"\n--- {'REUSSI' if ok else 'ECHEC : ' + raison} ({duree} s) ---\n")
    p.f.close()
    r = json.loads(RESULTATS.read_text(encoding="utf-8")) if RESULTATS.exists() else {}
    r[nom] = {"statut": "REUSSI" if ok else "ECHEC", "duree": duree, "fichier": fichier}
    RESULTATS.write_text(json.dumps(r, indent=1), encoding="utf-8")
    bilan()
    if not ok:
        journaux(p, nom)
        sys.exit(f"\nEtape en echec. Lisez preuves/{fichier}, puis relancez : python demo.py depuis {nom}")


def main():
    noms = [e[0] for e in ETAPES]
    a = sys.argv[1:]
    if not a:
        print(__doc__)
        for i, e in enumerate(ETAPES, 1):
            print(f"  {i:>2}. {e[0]:<15} {e[1]:<46} {e[2]}")
    elif a[0] == "arreter":
        subprocess.run(["docker", "compose", "stop"], cwd=ICI)
    elif a[0] == "nettoyer":
        if input("Supprimer les conteneurs et les donnees Docker de ce projet ? (oui/non) ") == "oui":
            subprocess.run(["docker", "compose", "down", "-v"], cwd=ICI)
    elif a[0] in ("tout", "depuis") or a[0] in noms:
        if a[0] == "depuis" and (len(a) < 2 or a[1] not in noms):
            sys.exit("Precisez une etape : " + ", ".join(noms))
        choix = ETAPES if a[0] == "tout" else ETAPES[noms.index(a[1]):] if a[0] == "depuis" else [ETAPES[noms.index(a[0])]]
        for e in choix:
            executer(e)
        print("\nTermine. Resume : preuves/BILAN.md")
    else:
        sys.exit("Etape inconnue. Lancez : python demo.py")


if __name__ == "__main__":
    main()

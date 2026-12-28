"""Lance la demonstration, ou la reprend a la premiere etape non reussie, puis recree le rapport.
Bouton Run de VS Code, ou : python lancer.py"""
import json
import pathlib
import subprocess
import sys

import demo

ICI = pathlib.Path(__file__).resolve().parent
resultats = json.loads(demo.RESULTATS.read_text(encoding="utf-8")) if demo.RESULTATS.exists() else {}
a_faire = [e[0] for e in demo.ETAPES if resultats.get(e[0], {}).get("statut") != "REUSSI"]

# Services a redemarrer apres une correction de configuration (un nom par ligne)
liste = ICI / "preuves" / "a_redemarrer.txt"
if liste.exists() and liste.read_text().split():
    subprocess.run(["docker", "compose", "up", "-d", "--force-recreate", *liste.read_text().split()], cwd=ICI, check=True)
    liste.write_text("")

# Etapes a rejouer dans un ordre choisi (separees par des espaces)
refaire = ICI / "preuves" / "a_refaire.txt"
if refaire.exists() and refaire.read_text().split():
    etapes = refaire.read_text().split()
    refaire.write_text("")
    for nom in etapes:
        commande = [nom] if nom.endswith(".py") else ["demo.py", nom]  # une etape, ou un script
        if subprocess.run([sys.executable, *commande], cwd=ICI).returncode:
            sys.exit(f"Etape a corriger : {nom}")
    a_faire = []

code = 0
if a_faire:
    if a_faire[0] in ("hive", "deux_moteurs"):
        try:
            demo.attendre("HiveServer2 pret", lambda: demo.sain("hive-server"), 300)
        except demo.Echec as e:
            demo.journaux(None, "hive-server")
            sys.exit(str(e))
    code = subprocess.run([sys.executable, "demo.py", "depuis", a_faire[0]], cwd=ICI).returncode
if code == 0:
    code = subprocess.run([sys.executable, "rapport/generer.py"], cwd=ICI).returncode
sys.exit(code)

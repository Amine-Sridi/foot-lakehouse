"""Cree rapport/rapport.pdf. Les preuves presentes dans preuves/ sont inserees automatiquement."""
import html
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys

R = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(R))
import demo  # noqa: E402

# etape -> (debut de l'extrait, nombre de lignes)
EXTRAITS = {
    "demarrer": (r"^SERVICE", 15), "donnees": (r"^Fichiers :", 4), "hdfs": (r"^Status:", 4),
    "mapreduce": (r"MAXIMUM : Passe", 1), "sqoop": (r"Retrieved 64", 1), "hive": (r"Taille du texte", 8),
    "silver": (r"Partitionnement cache", 3), "gold": (r"Habitude des 4", 9), "deux_moteurs": (r"^\\| actions_silver", 16),
    "kafka": (r"PANNE SIMULEE", 14), "direct": (r"SELECT minute, equipe, points, moyenne, ecart FROM alertes", 28),
    "groupes": (r"\[A\] messages", 12), "reconciliation": (r"Aucune perte", 10), "iceberg": (r"2\. Time travel", 4),
}


def svg(nom):
    s = (R / "docs/schemas" / f"{nom}.svg").read_text(encoding="utf-8")
    s = s[s.index("<svg"):]
    return re.sub(r'width="[\d.]+pt" height="[\d.]+pt"', "", s, count=1)


def preuves():
    f = R / "preuves/resultats.json"
    res = json.loads(f.read_text(encoding="utf-8")) if f.exists() else {}
    if not res:
        return ("<p class='note'><b>À compléter.</b> Les preuves d'exécution sur le cluster Docker n'ont pas encore été "
                "produites. Lancez <code>python demo.py tout</code>, puis <code>python rapport/generer.py</code> : "
                "cette section se remplira avec les sorties réelles.</p>")
    t = "<table><tr><th>Étape</th><th>Technologie</th><th>Résultat</th><th>Durée</th></tr>"
    for i, (nom, techno, *_) in enumerate(demo.ETAPES, 1):
        x = res.get(nom)
        t += (f"<tr><td>{i}. {nom}</td><td>{html.escape(techno)}</td><td>{x['statut'] if x else 'non lancé'}</td>"
              f"<td>{str(x['duree']) + ' s' if x else '-'}</td></tr>")
    t += "</table>"
    for nom, techno, quoi, *_ in demo.ETAPES:
        if nom not in res or nom not in EXTRAITS:
            continue
        lignes = (R / "preuves" / res[nom]["fichier"]).read_text(encoding="utf-8").split("\n")
        debut = next((i for i, l in enumerate(lignes) if re.search(EXTRAITS[nom][0], l)), None)
        if debut is not None:
            bloc = "\n".join(l[:118] for l in lignes[debut:debut + EXTRAITS[nom][1]])
            t += f"<div class='bloc'><h3>{html.escape(techno)} : {html.escape(quoi)}</h3><pre>{html.escape(bloc)}</pre></div>"
    for nom, legende in (("direct_1_55e_minute", "Le direct à la 55e minute. Le but tunisien vient d'arriver dans la liste, le score suit au lot suivant"),
                         ("direct_2_78e_minute", "La même page une vingtaine de secondes plus tard, sans recharger"),
                         ("les_32_equipes", "Bonus : la page des 32 équipes, après la réconciliation")):
        ecran = R / "preuves" / f"ecran_{nom}.png"
        if ecran.exists():
            t += f"<div class='bloc'><h3>{legende}</h3><img src='{ecran.as_uri()}'></div>"
    return t


def navigateur():
    candidats = ["google-chrome", "chromium", "chrome", "msedge",
                 r"C:\Program Files\Google\Chrome\Application\chrome.exe",
                 r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe",
                 r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
                 "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"]
    for c in candidats:
        if shutil.which(c) or os.path.exists(c):
            return shutil.which(c) or c
    sys.exit("Chrome ou Edge introuvable : ouvrez rapport/rapport.html et imprimez-le en PDF.")


def main():
    page = (R / "rapport/modele.html").read_text(encoding="utf-8")
    page = re.sub(r"\{\{svg:(.+?)\}\}", lambda m: svg(m[1]), page).replace("{{preuves}}", preuves())
    sortie = R / "rapport/rapport.html"
    sortie.write_text(page, encoding="utf-8")
    pdf = R / "rapport/rapport.pdf"
    subprocess.run([navigateur(), "--headless=new", "--no-sandbox", "--disable-gpu", "--no-pdf-header-footer",
                    f"--print-to-pdf={pdf}", sortie.as_uri()], check=True, capture_output=True)
    sortie.unlink()
    print("Rapport cree :", pdf)


if __name__ == "__main__":
    main()

"""Tableau de bord temps reel : lit Cassandra chaque seconde et pousse l'etat aux navigateurs (WebSocket)."""
import asyncio
import contextlib
import json
import os
import pathlib

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

ICI = pathlib.Path(__file__).parent
DRAPEAUX = {
    "Angleterre": "gb-eng", "Allemagne": "de", "France": "fr", "Espagne": "es", "Suisse": "ch", "Danemark": "dk",
    "Tunisie": "tn", "Japon": "jp", "Argentine": "ar", "Portugal": "pt", "Brésil": "br", "Belgique": "be",
    "Uruguay": "uy", "Croatie": "hr", "Serbie": "rs", "Sénégal": "sn", "Maroc": "ma", "Pologne": "pl",
    "Corée du Sud": "kr", "Australie": "au", "Mexique": "mx", "Costa Rica": "cr", "Iran": "ir",
    "Arabie saoudite": "sa", "Pays de Galles": "gb-wls", "Pays-Bas": "nl", "Canada": "ca", "États-Unis": "us",
    "Cameroun": "cm", "Équateur": "ec", "Qatar": "qa", "Ghana": "gh"}
TABLES = ("matchs_direct", "tranches_direct", "alertes", "fil_actions")


class Cassandra:
    """Une requete par partition (un match) : aucun ALLOW FILTERING."""

    def __init__(self):
        from cassandra.cluster import Cluster
        from cassandra.query import dict_factory
        self.session = Cluster([os.getenv("CASSANDRA", "cassandra")]).connect("football")
        self.session.row_factory = dict_factory

    def lire(self):
        ex = lambda q, *a: list(self.session.execute(q, a))
        matchs = ex("SELECT * FROM matchs_direct")
        par_match = lambda t: [r for m in matchs for r in ex(f"SELECT * FROM {t} WHERE id_match = %s", m["id_match"])]
        return {"matchs_direct": matchs, **{t: par_match(t) for t in TABLES[1:]},
                "mesures_flux": ex("SELECT * FROM mesures_flux WHERE cle = 'flux' LIMIT 500")}

    def stats(self):
        return list(self.session.execute("SELECT * FROM stats_equipe"))


def construire_etat(d):
    """Fusionne la vue temps reel et l'habitude calculee par le batch : role de la couche de service."""
    matchs = []
    for m in sorted(d["matchs_direct"], key=lambda m: -m["id_match"]):
        tr = [t for t in d["tranches_direct"] if t["id_match"] == m["id_match"]]
        debuts = sorted({t["debut_tranche"] for t in tr})
        equipes = []
        for nom in (m["domicile"], m["exterieur"]):
            siennes = {t["debut_tranche"]: t for t in tr if t["equipe"] == nom}
            equipes.append({
                "nom": nom,
                "buts": sum(t["buts"] for t in siennes.values()),
                "tirs": sum(t["tirs"] for t in siennes.values()),
                "habitude": next((t["moyenne"] for t in siennes.values()), None),
                "tranches": [siennes[x]["points"] if x in siennes else 0 for x in debuts],
            })
        minutes = [max(t["minute"] for t in tr if t["debut_tranche"] == x) for x in debuts]
        # "En ce moment" = la tranche en cours et la precedente (5 a 10 minutes de jeu)
        recents = [sum(e["tranches"][-2:]) for e in equipes]
        total = sum(recents)
        matchs.append({
            "id": m["id_match"], "phase": m["phase"], "minute": max(minutes, default=0), "minutes": minutes,
            "equipes": equipes, "part": round(100 * recents[0] / total) if total else 50,
            "alertes": [{k: a[k] for k in ("equipe", "minute", "points", "moyenne")} for a in
                        sorted((a for a in d["alertes"] if a["id_match"] == m["id_match"]),
                               key=lambda a: a["debut_tranche"], reverse=True)][:3],
            "fil": [{k: f[k] for k in ("minute", "equipe", "type_action", "joueur", "est_but")} for f in
                    sorted((f for f in d["fil_actions"] if f["id_match"] == m["id_match"]),
                           key=lambda f: -f["numero"])][:5],
        })
    mes = d["mesures_flux"]
    return {"matchs": matchs, "messages": sum(x["messages"] for x in mes),
            "latence": mes[0]["latence_s"] if mes else None}


clients: set[WebSocket] = set()
stats: list = []
etat = {"matchs": [], "messages": 0, "latence": None}


async def boucle():
    global etat
    source = None
    while True:
        try:
            source = source or await asyncio.to_thread(Cassandra)
            stats[:] = [{**s, "drapeau": DRAPEAUX.get(s["equipe"])} for s in await asyncio.to_thread(source.stats)]
            nouveau = construire_etat(await asyncio.to_thread(source.lire))
            if nouveau != etat:
                etat = nouveau
                for ws in list(clients):
                    try:
                        await ws.send_text(json.dumps(etat))
                    except Exception:
                        clients.discard(ws)
        except Exception as e:
            print("Cassandra indisponible, nouvel essai :", e, flush=True)
            source = None
            await asyncio.sleep(4)
        await asyncio.sleep(1)


@contextlib.asynccontextmanager
async def vie(_):
    tache = asyncio.create_task(boucle())
    yield
    tache.cancel()


app = FastAPI(lifespan=vie)
app.mount("/drapeaux", StaticFiles(directory=ICI / "static" / "drapeaux"))


@app.get("/")
def page():
    return FileResponse(ICI / "static" / "index.html")


@app.get("/equipes")
def page_equipes():
    return FileResponse(ICI / "static" / "equipes.html")


@app.get("/stats")
def lire_stats():
    return stats


@app.get("/etat")
def lire_etat():
    return etat


@app.websocket("/ws")
async def ws(socket: WebSocket):
    await socket.accept()
    clients.add(socket)
    await socket.send_text(json.dumps(etat))
    try:
        while True:
            await socket.receive_text()
    except WebSocketDisconnect:
        clients.discard(socket)

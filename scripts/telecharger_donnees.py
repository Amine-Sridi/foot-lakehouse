"""Etape 1 - Telecharge UNIQUEMENT les 64 matchs de la Coupe du monde 2022 (~200 Mo).

Source : StatsBomb Open Data (https://github.com/statsbomb/open-data).
Un fichier JSON par match. Rien n'est telecharge deux fois.
"""
import concurrent.futures as cf
import json
import pathlib
import urllib.request

BASE = "https://raw.githubusercontent.com/statsbomb/open-data/master/data"
COMPETITION, SAISON = 43, 106            # Coupe du monde 2022
SORTIE = pathlib.Path("/data") if pathlib.Path("/data").exists() else pathlib.Path("data")


def lire(url):
    for essai in range(4):
        try:
            with urllib.request.urlopen(url, timeout=60) as r:
                return r.read()
        except Exception:
            if essai == 3:
                raise


def main():
    brut = SORTIE / "brut"
    brut.mkdir(parents=True, exist_ok=True)
    calendrier = brut / "matchs.json"
    if not calendrier.exists():
        calendrier.write_bytes(lire(f"{BASE}/matches/{COMPETITION}/{SAISON}.json"))
    matchs = json.loads(calendrier.read_text(encoding="utf-8"))

    def un_match(m):
        cible = brut / "actions" / f"{m['match_id']}.json"
        cible.parent.mkdir(exist_ok=True)
        if not cible.exists():
            tmp = cible.with_suffix(".tmp")
            tmp.write_bytes(lire(f"{BASE}/events/{m['match_id']}.json"))
            tmp.rename(cible)
        return cible.stat().st_size

    with cf.ThreadPoolExecutor(8) as pool:
        tailles = list(pool.map(un_match, matchs))
    print(f"Fichiers : {len(tailles)} | volume brut : {sum(tailles) / 1e6:.1f} Mo")


if __name__ == "__main__":
    main()

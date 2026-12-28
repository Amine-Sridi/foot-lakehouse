"""Etape 2 - Prepare les fichiers dont chaque brique a besoin.

Historique (62 matchs, couche batch)      -> data/brut/historique/*.json  (JSON brut, inchange)
                                          -> data/prepare/actions.tsv     (texte, pour MapReduce et Hive)
Direct (2 matchs joues EN MEME TEMPS)     -> data/prepare/flux.jsonl      (rejoue dans Kafka)
Referentiel (base "metier")               -> data/prepare/*.csv           (charge dans PostgreSQL puis Sqoop)
"""
import csv
import datetime as dt
import json
import pathlib

RACINE = pathlib.Path("/data") if pathlib.Path("/data").exists() else pathlib.Path("data")
BRUT, PREP = RACINE / "brut", RACINE / "prepare"

# Tunisie-France et Australie-Danemark : 30/11/2022, meme coup d'envoi (15h00 UTC)
MATCHS_DIRECT = {3857275, 3857257}

EQUIPES = {
    768: "Angleterre", 770: "Allemagne", 771: "France", 772: "Espagne", 773: "Suisse",
    776: "Danemark", 777: "Tunisie", 778: "Japon", 779: "Argentine", 780: "Portugal",
    781: "Brésil", 782: "Belgique", 783: "Uruguay", 785: "Croatie", 786: "Serbie",
    787: "Sénégal", 788: "Maroc", 789: "Pologne", 791: "Corée du Sud", 792: "Australie",
    794: "Mexique", 795: "Costa Rica", 797: "Iran", 799: "Arabie saoudite", 907: "Pays de Galles",
    941: "Pays-Bas", 1833: "Canada", 1839: "États-Unis", 2722: "Cameroun", 3565: "Équateur",
    3566: "Qatar", 4885: "Ghana",
}

# id -> (nom francais, explication pour un lecteur qui ne connait pas le football)
TYPES = {
    30: ("Passe", "Un joueur envoie le ballon à un coéquipier"),
    42: ("Réception", "Un joueur reçoit une passe"),
    43: ("Conduite de balle", "Un joueur avance avec le ballon"),
    16: ("Tir", "Un joueur frappe vers le but adverse pour marquer"),
    17: ("Pressing", "Un joueur gêne l'adversaire qui a le ballon"),
    2: ("Récupération", "Une équipe reprend le ballon"),
    4: ("Duel", "Deux joueurs se disputent le ballon"),
    9: ("Dégagement", "Un défenseur éloigne le ballon de son but"),
    6: ("Blocage", "Un joueur arrête la trajectoire du ballon"),
    14: ("Dribble", "Un joueur tente de passer un adversaire avec le ballon"),
    23: ("Gardien", "Action du gardien de but"),
    22: ("Faute commise", "Geste interdit sanctionné par l'arbitre"),
    21: ("Faute subie", "Le joueur a subi une faute"),
    38: ("Mauvais contrôle", "Le joueur perd le ballon en le recevant"),
    3: ("Ballon perdu", "Le joueur se fait prendre le ballon"),
    10: ("Interception", "Un joueur coupe une passe adverse"),
    39: ("Joueur dribblé", "Le défenseur a été dépassé"),
    19: ("Remplacement", "Un joueur en remplace un autre"),
    40: ("Arrêt blessure", "Jeu arrêté pour une blessure"),
    18: ("Début de période", "Coup d'envoi d'une période"),
    34: ("Fin de période", "Fin d'une période"),
    36: ("Changement tactique", "L'équipe change d'organisation"),
    33: ("Ballon disputé", "Ballon que deux joueurs peuvent atteindre"),
    41: ("Balle à terre", "L'arbitre remet le ballon en jeu"),
    35: ("Composition", "Liste des joueurs au départ"),
    28: ("Protection", "Un joueur protège le ballon avec son corps"),
    27: ("Joueur sorti", "Un joueur quitte le terrain"),
    26: ("Joueur entré", "Un joueur revient sur le terrain"),
    24: ("Mauvais comportement", "Sanction hors action de jeu"),
    37: ("Erreur", "Erreur menant à un tir adverse"),
    8: ("Hors-jeu", "Joueur placé trop près du but adverse"),
    25: ("But contre son camp (pour)", "But offert par l'adversaire"),
    20: ("But contre son camp (contre)", "Un joueur marque par erreur dans son propre but"),
}

PHASES = {
    "Group Stage": "Phase de groupes", "Round of 16": "Huitième de finale",
    "Quarter-finals": "Quart de finale", "Semi-finals": "Demi-finale",
    "3rd Place Final": "Match pour la 3e place", "Final": "Finale",
}


def secondes(ts):
    h, m, s = ts.split(":")
    return int(h) * 3600 + int(m) * 60 + float(s)


def aplatir(match, evenements):
    """Un evenement JSON imbrique -> un dictionnaire plat, avec une vraie date-heure.

    Dans la source, le chronometre repart a zero a chaque periode : on additionne donc
    la duree des periodes precedentes et une pause (15 min a la mi-temps, 5 min sinon).
    """
    debut = dt.datetime.fromisoformat(f"{match['match_date']}T{match['kick_off'][:8]}")
    duree = {}
    for e in evenements:
        duree[e["period"]] = max(duree.get(e["period"], 0.0), secondes(e["timestamp"]))
    decalage, total = {}, 0.0
    for p in sorted(duree):
        decalage[p] = total
        total += duree[p] + (900 if p == 1 else 300)
    for e in evenements:
        ts = debut + dt.timedelta(seconds=decalage[e["period"]] + secondes(e["timestamp"]))
        pos = e.get("location") or [None, None]
        issue = (e.get("shot") or e.get("pass") or {}).get("outcome", {}).get("name")
        yield {
            "id_action": e["id"], "id_match": match["match_id"], "numero": e["index"],
            "periode": e["period"], "minute": e["minute"], "seconde": e["second"],
            "ts_action": ts.isoformat(sep=" ", timespec="milliseconds"),
            "id_equipe": e["team"]["id"], "id_type": e["type"]["id"],
            "joueur": e.get("player", {}).get("name"), "x": pos[0], "y": pos[1], "issue": issue,
            "origine": e.get("play_pattern", {}).get("name"),
        }


def ecrire_csv(nom, entete, lignes):
    with open(PREP / nom, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(entete)
        w.writerows(lignes)


def main():
    (BRUT / "historique").mkdir(exist_ok=True)
    PREP.mkdir(exist_ok=True)
    matchs = json.loads((BRUT / "matchs.json").read_text(encoding="utf-8"))
    matchs.sort(key=lambda m: (m["match_date"], m["kick_off"], m["match_id"]))
    flux, n_hist = [], 0
    with open(PREP / "actions.tsv", "w", encoding="utf-8", newline="\n") as tsv:
        for m in matchs:
            source = BRUT / "actions" / f"{m['match_id']}.json"
            cible = BRUT / "historique" / source.name
            direct = m["match_id"] in MATCHS_DIRECT
            if not source.exists():
                source = cible                       # deja range lors d'un passage precedent
            actions = list(aplatir(m, json.loads(source.read_text(encoding="utf-8"))))
            if direct:
                flux += actions
                continue
            if source != cible:
                source.replace(cible)                # deplace, pas copie : economie de disque
            for a in actions:
                jour, heure = a["ts_action"].split(" ")
                tsv.write("\t".join([jour, heure[:8], str(a["id_match"]), EQUIPES[a["id_equipe"]],
                                     TYPES[a["id_type"]][0], a["joueur"] or "-", str(a["minute"])]) + "\n")
                n_hist += 1
    flux.sort(key=lambda a: (a["ts_action"], a["id_match"], a["numero"]))
    with open(PREP / "flux.jsonl", "w", encoding="utf-8", newline="\n") as f:
        for a in flux:
            f.write(json.dumps(a, ensure_ascii=False) + "\n")

    ecrire_csv("equipes.csv", ["id_equipe", "nom"], sorted(EQUIPES.items()))
    ecrire_csv("types_action.csv", ["id_type", "nom", "explication"],
               [(k, *v) for k, v in sorted(TYPES.items())])
    ecrire_csv("matchs.csv", ["id_match", "coup_envoi", "phase", "id_domicile", "id_exterieur",
                              "buts_domicile", "buts_exterieur", "stade", "en_direct"],
               [(m["match_id"], f"{m['match_date']} {m['kick_off'][:8]}",
                 PHASES[m["competition_stage"]["name"]], m["home_team"]["home_team_id"],
                 m["away_team"]["away_team_id"], m["home_score"], m["away_score"],
                 (m.get("stadium") or {}).get("name", "").strip(), m["match_id"] in MATCHS_DIRECT)
                for m in matchs])
    print(f"Historique : {len(matchs) - len(MATCHS_DIRECT)} matchs, {n_hist} actions")
    print(f"Direct     : {len(MATCHS_DIRECT)} matchs, {len(flux)} actions")


if __name__ == "__main__":
    main()

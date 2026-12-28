"""Rejoue les deux matchs du 30/11/2022 dans Kafka, comme s'ils se jouaient maintenant.

Cle = id_match : toutes les actions d'un match vont dans la meme partition, donc dans l'ordre.
Pour prouver la robustesse du pipeline, on simule deux defauts courants d'un vrai flux :
des messages envoyes deux fois et des messages en retard.
"""
import argparse
import datetime as dt
import json
import random
import time

BOOTSTRAP = "kafka-1:9092,kafka-2:9092,kafka-3:9092"


def perturber(actions, doublons, retards, graine):
    """Ajoute des doublons et deplace quelques messages 5 a 40 positions plus loin."""
    alea = random.Random(graine)
    file = []
    for i, a in enumerate(actions):
        rang = i + (alea.randint(5, 40) + 0.5 if alea.random() < retards else 0)
        file.append((rang, a))
        if alea.random() < doublons:
            file.append((rang + alea.randint(1, 10) + 0.25, a))
    file.sort(key=lambda x: x[0])
    return (a for _, a in file)


def main():
    from confluent_kafka import Producer

    p = argparse.ArgumentParser()
    p.add_argument("--fichier", default="/data/prepare/flux.jsonl")
    p.add_argument("--topic", default="actions-foot")
    p.add_argument("--bootstrap", default=BOOTSTRAP)
    p.add_argument("--vitesse", type=float, default=60, help="60 = une minute de match par seconde ; 0 = au maximum")
    p.add_argument("--doublons", type=float, default=0.02)
    p.add_argument("--retards", type=float, default=0.01)
    args = p.parse_args()

    actions = [json.loads(l) for l in open(args.fichier, encoding="utf-8")]
    messages = list(perturber(actions, args.doublons, args.retards, 7))
    producteur = Producer({
        "bootstrap.servers": args.bootstrap,
        "acks": "all",                 # attendre les copies a jour (ISR)
        "enable.idempotence": True,    # pas de doublon cree par une re-emission reseau
        "linger.ms": 20, "compression.type": "lz4",
    })
    livres, erreurs = {}, 0

    def accuse(err, msg):
        nonlocal erreurs
        if err:
            erreurs += 1
            print("ECHEC :", err)
        else:
            livres[msg.partition()] = livres.get(msg.partition(), 0) + 1

    temps_match, minute_affichee = None, -10
    for a in messages:
        t = dt.datetime.fromisoformat(a["ts_action"])
        if args.vitesse and temps_match and t > temps_match:
            # la pause de la mi-temps est raccourcie a 2 secondes
            time.sleep(min((t - temps_match).total_seconds() / args.vitesse, 2))
        temps_match = max(t, temps_match or t)
        producteur.produce(args.topic, key=str(a["id_match"]),
                           value=json.dumps({**a, "ts_envoi": time.time()}, ensure_ascii=False),
                           on_delivery=accuse)
        producteur.poll(0)
        if a["minute"] >= minute_affichee + 10:
            minute_affichee = a["minute"]
            print(f"minute {minute_affichee:>3} du match envoyee", flush=True)
    producteur.flush()
    print(f"Messages envoyes : {len(messages)} (dont {len(messages) - len(actions)} doublons simules) "
          f"| erreurs : {erreurs}")
    print("Messages par partition :", dict(sorted(livres.items())))


if __name__ == "__main__":
    main()

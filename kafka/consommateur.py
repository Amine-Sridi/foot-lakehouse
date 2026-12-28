"""Consommateur Python (TP3, section 3.4) : montre le role d'un groupe et l'ordre par partition."""
import argparse
import collections
import json
import time

from confluent_kafka import Consumer

p = argparse.ArgumentParser()
p.add_argument("--groupe", default="g-demo")
p.add_argument("--topic", default="actions-foot")
p.add_argument("--secondes", type=float, default=15)
p.add_argument("--nom", default="A")
args = p.parse_args()

c = Consumer({"bootstrap.servers": "kafka-1:9092,kafka-2:9092,kafka-3:9092", "group.id": args.groupe,
              "auto.offset.reset": "earliest", "enable.auto.commit": True})
c.subscribe([args.topic], on_assign=lambda _, ps: print(
    f"[{args.nom}] partitions attribuees : {sorted(x.partition for x in ps)}", flush=True))
lus, matchs = collections.Counter(), collections.defaultdict(set)
fin = time.time() + args.secondes
while time.time() < fin:
    m = c.poll(0.5)
    if m is None or m.error():
        continue
    lus[m.partition()] += 1
    matchs[m.partition()].add(json.loads(m.value())["id_match"])
c.close()
print(f"[{args.nom}] messages lus par partition : {dict(sorted(lus.items()))}")
print(f"[{args.nom}] matchs par partition       : { {k: sorted(v) for k, v in sorted(matchs.items())} }")

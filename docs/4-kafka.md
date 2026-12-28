# Kafka en mode KRaft (TP3, section 3)

**À quoi ça sert ici.** Kafka reçoit les actions au fil du match, les conserve et les redistribue. Le producteur rejoue deux matchs réels, 60 fois plus vite.

| Choix | Pourquoi |
|---|---|
| Clé = `id_match` | Les actions d'un match restent dans la même partition, donc dans l'ordre |
| 3 nœuds, 3 copies | Le service continue si un nœud tombe |
| `acks=all`, `min.insync.replicas=2` | Un message n'est accepté que s'il existe en deux copies |
| 2 % de doublons, 1 % de retards | Défauts simulés volontairement pour tester le pipeline |

**La panne simulée.** `python demo.py kafka` arrête `kafka-3`. La colonne `Isr` passe de trois à deux copies, et les partitions gardent un chef. Au redémarrage, `kafka-3` revient dans la liste.

**Les groupes.** `python demo.py groupes` lance deux consommateurs du même groupe : Kafka leur partage les 3 partitions.

**Limite connue.** Avec seulement 2 matchs, donc 2 clés, au moins une des 3 partitions reste vide. Avec plus de matchs, la charge se répartirait mieux.

**Question possible : pourquoi pas ZooKeeper ?** En mode KRaft, Kafka gère lui-même ses métadonnées. Il y a un système de moins à déployer.

# HDFS, MapReduce et YARN (TP1)

**À quoi ça sert ici.** HDFS garde les fichiers bruts des 62 matchs. MapReduce répond à deux questions simples. YARN attribue la mémoire et les processeurs aux programmes.

**Lien avec le TP1**

| Exercice du TP1 | Notre programme |
|---|---|
| Moyen de paiement le plus utilisé | `TypeActionPlusFrequent.java` : type d'action le plus fréquent |
| Magasin ayant réalisé le plus de ventes | `EquipeAvecPlusDeTirs.java` : équipe ayant le plus tiré au but |

**Comment ça marche.** Le *mapper* lit une ligne et émet `(Passe, 1)`. Le *combiner* additionne sur place pour envoyer moins de données sur le réseau. Le *reducer* fait le total et garde le maximum.

**Lancer :** `python demo.py hdfs` puis `python demo.py mapreduce`

**Résultat attendu**

```
*** MAXIMUM : Passe       66428
*** MAXIMUM : Argentine   110
```

Ces valeurs ont été obtenues en exécutant les deux programmes en mode local Hadoop.

**Question possible : pourquoi un seul reducer ?** Le maximum est global. Avec plusieurs reducers, chacun trouverait seulement le maximum de sa partie.

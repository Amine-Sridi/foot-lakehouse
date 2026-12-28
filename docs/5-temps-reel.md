# Temps réel, Cassandra et tableau de bord (TP3 section 3.5, TP4)

![Le direct](schemas/3-direct.svg)

**Ce que fait `spark/04_flux.py`**

1. Lit Kafka par petits lots.
2. Ignore les messages reçus deux fois et accepte ceux qui ont jusqu'à 2 minutes de retard (*watermark*).
3. Additionne les points d'attaque par tranche de 5 minutes.
4. Compare à l'habitude calculée par le batch. À partir de 2 écarts-types au-dessus de la moyenne, c'est une alerte.
5. Écrit dans Cassandra pour l'affichage et dans Iceberg pour l'archive.

**Cassandra.** Une table par question du tableau de bord. Toutes les données d'un match sont dans une seule partition, donc une seule lecture suffit.

**La preuve la plus importante : `spark/05_reconciliation.py`.** Après le match, le batch recalcule tout depuis l'archive et compare avec ce que le direct avait affiché. Les deux doivent donner exactement les mêmes chiffres. Les deux couches utilisent le même fichier de règles, `spark/commun.py`.

**Lancer :** `python demo.py direct` (http://localhost:3000), puis `python demo.py reconciliation`.

**Différence avec le TP4.** Le TP4 utilise Java et Spring Boot. Nous utilisons Python pour Spark Streaming (comme au TP3) et pour le tableau de bord, avec le même principe : lecture de Cassandra et envoi par WebSocket.

**Question possible : si le job s'arrête, perd-on des données ?** Non. Spark garde sa position dans un *checkpoint* sur HDFS et reprend au bon endroit. Les écritures dans Cassandra remplacent la même ligne, donc les refaire ne crée pas de doublon.

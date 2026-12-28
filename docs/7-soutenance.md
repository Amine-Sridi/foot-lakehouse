# Guide de soutenance (environ 10 minutes)

**Avant :** lancez `python demo.py tout` la veille, puis `python demo.py arreter`. Le jour même : ouvrez Docker Desktop, puis lancez `python demo.py direct`. Cette commande redémarre seulement les services utiles, puis joue les matchs. Comptez 1 à 3 minutes avant le coup d'envoi. Ne lancez pas `docker compose up -d` : tous les services ensemble demandent trop de mémoire.

**Plan B :** si Docker ne démarre pas, montrez [la vidéo](../video/demo.mp4), qui contient le même direct.

| Temps | Montrer | Dire |
|---|---|---|
| 1 min | README, tableau des analogies | « Une action de football, c'est une commande du TP2. Nous voulons savoir qui attaque, et si c'est inhabituel. » |
| 2 min | Schéma d'architecture | « En bas, le passé. En haut, le présent. À droite, on les réunit. » |
| 1 min | `preuves/05_mapreduce.txt` | « Les deux exercices du TP1, sur nos données. » |
| 1 min | `preuves/10_silver.txt` | « Bronze garde tout, Silver corrige, Gold répond. » |
| 3 min | `python demo.py direct` et http://localhost:3000 | Racontez l'histoire ci-dessous |
| 1 min | `python demo.py reconciliation` | « Le direct et le batch donnent les mêmes chiffres. » |
| 1 min | `preuves/18_iceberg.txt` | « On peut relire la table d'avant le match. » |

**L'histoire à raconter.** Le 30 novembre 2022, deux matchs se jouent en même temps, et deux équipes sur quatre vont continuer la compétition. À la 58e minute, la Tunisie marque contre la France : elle est qualifiée. Moins de trois minutes plus tard, l'Australie marque dans l'autre match : la Tunisie est éliminée, alors qu'elle gagne. Il fallait suivre **les deux flux à la fois** pour le comprendre.

**À surveiller sur l'écran :** en fin de match, la France attaque plus de 4 fois plus que d'habitude et l'alerte apparaît.

## Questions probables

- **L'indicateur prédit-il le vainqueur ?** Non, et ce n'est pas son but. Il décrit qui attaque maintenant. Sur 160 buts étudiés, l'équipe qui attaquait le plus avant le but a marqué 102 fois (64 %). Une équipe qui perd attaque souvent davantage.
- **Est-ce du vrai temps réel ?** Les données sont réelles, le direct est rejoué en accéléré. Le cahier des charges demande une activité simulée.
- **L'habitude est-elle fiable ?** Avec prudence : la Tunisie et le Danemark n'ont que 2 matchs dans l'historique, la France 6.
- **Pourquoi Cassandra et pas Hive pour l'écran ?** L'écran lit chaque seconde. Cassandra trouve un match directement ; Hive lance une requête d'analyse.

# Qui attaque en ce moment, et est-ce inhabituel ?

Plateforme Big Data Lakehouse + Lambda temps réel. Projet Big Data 2026-2027, ENIT.
**Équipe :** Mohamed Aziz Ncir, Ahmed Ben Chaaben, Amine Sridi. **Encadrante :** Mariem Zaouali.

[![Le tableau de bord en direct](docs/direct.gif)](video/demo.mp4?raw=true)

| | |
|---|---|
| **Vidéo de démonstration** (2 min 54, voix et sous-titres en français) | [Télécharger demo.mp4](video/demo.mp4?raw=true) (4 Mo) |
| **Rapport** (PDF) | [rapport/rapport.pdf](rapport/rapport.pdf) |
| **Preuves** : les commandes et leurs sorties réelles, étape par étape | [preuves/BILAN.md](preuves/BILAN.md) |
| **Exigences du cahier des charges et TPs couverts** | [docs/6-exigences.md](docs/6-exigences.md) |

## Le projet en trois phrases

Pendant un match de football, chaque geste d'un joueur est enregistré comme une ligne de données, exactement comme une commande dans le TP2 ou une mesure de capteur dans le TP4.
La couche **batch** étudie 62 matchs passés pour connaître l'habitude de chaque équipe.
La couche **temps réel** suit 2 matchs joués en même temps et signale quand une équipe attaque beaucoup plus que d'habitude.

![Architecture](docs/schemas/1-architecture.svg)

## Aucune connaissance du football n'est nécessaire

| Dans les TPs | Dans ce projet |
|---|---|
| Une commande (TP2, TP3) | Une **action** : passe, tir, etc. |
| Un restaurant, clé Kafka (TP3) | Un **match**, clé Kafka |
| Le chiffre d'affaires par ville (TP3) | Les **points d'attaque** par équipe |
| La température moyenne calculée en batch (TP4) | L'**habitude** de l'équipe, calculée en batch |
| La température en direct (TP4) | Les points d'attaque en direct |

**Points d'attaque :** ballon joué près du but adverse = 1 point, tir vers le but = 5 points, but = 10 points.

## Le direct, étape par étape

![Déroulé du direct](docs/schemas/3-direct.svg)

1. `kafka/producteur.py` rejoue les deux matchs, 60 fois plus vite, en envoyant chaque action dans Kafka.
2. Spark Structured Streaming enlève les doublons, compte les points par tranche de 5 minutes et compare avec l'habitude calculée en batch.
3. Cassandra stocke le résultat, et la page se met à jour toute seule par WebSocket.

## Résultats mesurés sur le cluster Docker (28/12/2026)

| Mesure | Résultat | Preuve |
|---|---|---|
| Étapes réussies | 18 sur 18 | [BILAN](preuves/BILAN.md) |
| Messages envoyés dans Kafka | 7 307, dont 149 doublons simulés | [direct](preuves/15_direct.txt) |
| Actions perdues | 0 sur 7 158 | [réconciliation](preuves/17_reconciliation.txt) |
| Direct comparé au batch | 86 tranches, 0 différence | [réconciliation](preuves/17_reconciliation.txt) |
| Délai entre l'envoi et le traitement | 2,0 s en moyenne, 3,8 s au maximum | [direct](preuves/15_direct.txt) |
| Panne d'un nœud Kafka | le cluster continue avec 2 copies, puis en retrouve 3 | [Kafka](preuves/13_kafka.txt) |
| Mêmes données en texte, Parquet, ORC | 15,3 Mo, 1,4 Mo, 0,6 Mo | [Hive](preuves/08_hive.txt) |
| Requête sur un seul jour | 1 fichier lu sur 45 | [Silver](preuves/10_silver.txt) |

## Bonus : les 32 équipes de la Coupe du monde 2022

Pour chaque équipe : résultats, tirs, passes, et surtout **quand, par où et comment** elle attaque.

![Les 32 équipes](preuves/ecran_les_32_equipes.png)

## Lancer la démonstration

Il faut Docker Desktop (8 Go de mémoire pour Docker, 10 de préférence) et Python 3.8 ou plus.

```
python demo.py            # affiche les 18 étapes
python demo.py tout       # lance tout et enregistre les preuves
python demo.py direct     # rejoue seulement le direct (pour la soutenance)
```

Sous Windows, un double-clic sur `LANCER.cmd` lance tout. `python lancer.py` reprend à la première étape non réussie.

Pendant l'étape `direct`, ouvrez **http://localhost:3000**. En cas d'échec : `python demo.py depuis <étape>`.

| Interface | Adresse |
|---|---|
| Tableau de bord | http://localhost:3000 |
| Bonus : les 32 équipes | http://localhost:3000/equipes |
| HDFS | http://localhost:9870 |
| YARN | http://localhost:8088 |
| Spark | http://localhost:8079 |

Arrêtez d'abord vos clusters de TP : ils utilisent les mêmes ports.

## Où trouver quoi

| Partie | Code | Explications |
|---|---|---|
| HDFS, MapReduce, YARN | `mapreduce/` | [docs/1-hdfs-mapreduce.md](docs/1-hdfs-mapreduce.md) |
| PostgreSQL, Sqoop, Hive | `postgres/`, `hive/` | [docs/2-sqoop-hive.md](docs/2-sqoop-hive.md) |
| Spark, Iceberg, Bronze/Silver/Gold | `spark/01` à `03`, `06` | [docs/3-lakehouse.md](docs/3-lakehouse.md) |
| Kafka | `kafka/` | [docs/4-kafka.md](docs/4-kafka.md) |
| Temps réel, Cassandra, tableau de bord | `spark/04` et `05`, `cassandra/`, `dashboard/` | [docs/5-temps-reel.md](docs/5-temps-reel.md) |
| Exigences et TPs couverts | | [docs/6-exigences.md](docs/6-exigences.md) |
| Présentation orale | | [docs/7-soutenance.md](docs/7-soutenance.md) |
| Vidéo (narration, montage) | `video/` | |
| Preuves (18 étapes réussies le 28/12/2026) | `preuves/` | [preuves/BILAN.md](preuves/BILAN.md) |

## Économiser de l'espace disque

- Seuls 64 fichiers sont téléchargés (200 Mo), pas les 13 Go environ de la source.
- La plupart des images sont celles des TPs, déjà présentes si vous les avez gardées. Celles de Spark, Hive et Sqoop ajoutent quelques fichiers `.jar` aux images des TPs.
- Après l'étape `hdfs`, `data/brut/historique` peut être supprimé : les fichiers sont dans HDFS.
- `python demo.py nettoyer` libère les données Docker du projet.

## Rapport

`python rapport/generer.py` recrée `rapport/rapport.pdf` et y insère les preuves (Chrome ou Edge requis).

## Vidéo

`python video/voix.py` crée la voix (Windows), puis `python video/film.py` monte `video/demo.mp4` à partir des sorties de `preuves/` et des états du tableau de bord enregistrés pendant un vrai direct. Le direct y est montré en accéléré.

Données : [StatsBomb Open Data](https://github.com/statsbomb/open-data). Drapeaux : flag-icons (licence MIT). Source à citer dans toute publication, avec le logo StatsBomb.

-- Couche de service : une table par question du tableau de bord (modelisation orientee requetes).
CREATE KEYSPACE IF NOT EXISTS football
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

-- Vue TEMPS REEL. "Comment evolue l'attaque des deux equipes dans ce match ?"
-- Partition = un match (une seule lecture) ; tri = tranche de 5 minutes puis equipe.
CREATE TABLE IF NOT EXISTS football.tranches_direct (
  id_match int, debut_tranche timestamp, equipe text,
  minute int, points bigint, tirs bigint, buts bigint, nb_actions bigint,
  moyenne double, ecart_type double, ecart double, maj timestamp,
  PRIMARY KEY ((id_match), debut_tranche, equipe));

-- "Quelles equipes attaquent anormalement plus que d'habitude ?"
CREATE TABLE IF NOT EXISTS football.alertes (
  id_match int, debut_tranche timestamp, equipe text,
  minute int, points bigint, moyenne double, ecart double,
  PRIMARY KEY ((id_match), debut_tranche, equipe));

-- "Quels sont les derniers tirs et buts ?" (le plus recent d'abord)
CREATE TABLE IF NOT EXISTS football.fil_actions (
  id_match int, numero int, minute int, equipe text, type_action text, joueur text, est_but int,
  PRIMARY KEY ((id_match), numero)) WITH CLUSTERING ORDER BY (numero DESC);

-- Debit et latence du pipeline, un enregistrement par micro-lot
CREATE TABLE IF NOT EXISTS football.mesures_flux (
  cle text, lot bigint, messages bigint, latence_s double, maj timestamp,
  PRIMARY KEY ((cle), lot)) WITH CLUSTERING ORDER BY (lot DESC);

-- Vues BATCH publiees par Spark
CREATE TABLE IF NOT EXISTS football.matchs_direct (
  id_match int PRIMARY KEY, domicile text, exterieur text, phase text, stade text);
CREATE TABLE IF NOT EXISTS football.classement_batch (
  equipe text PRIMARY KEY, nb_matchs bigint, points bigint, tirs bigint, buts bigint, points_par_match double);

-- BONUS : "Comment et quand chaque equipe attaque-t-elle ?" (page /equipes, 32 lignes)
CREATE TABLE IF NOT EXISTS football.stats_equipe (
  equipe text PRIMARY KEY, matchs bigint, victoires bigint, nuls bigint, defaites bigint,
  buts_pour bigint, buts_contre bigint, points_attaque bigint, points_par_match double,
  tirs bigint, tirs_cadres bigint, passes bigint, passes_reussies_pct double,
  quand_0 double, quand_1 double, quand_2 double, quand_3 double, quand_4 double, quand_5 double, quand_6 double,
  gauche_pct double, centre_pct double, droite_pct double,
  tirs_jeu_pct double, tirs_arretes_pct double, tirs_contre_pct double, tirs_penalty_pct double);

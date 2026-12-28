-- Base "metier" : le referentiel, tel qu'il existerait dans l'application d'un organisateur.
-- Il est importe dans HDFS avec Sqoop (TP2, section 3).
DROP TABLE IF EXISTS matchs, equipes, types_action;

CREATE TABLE equipes (
    id_equipe INT PRIMARY KEY,
    nom       VARCHAR(60) NOT NULL
);
CREATE TABLE types_action (
    id_type     INT PRIMARY KEY,
    nom         VARCHAR(60) NOT NULL,
    explication VARCHAR(200) NOT NULL
);
CREATE TABLE matchs (
    id_match       INT PRIMARY KEY,
    coup_envoi     TIMESTAMP NOT NULL,
    phase          VARCHAR(40) NOT NULL,
    id_domicile    INT NOT NULL REFERENCES equipes,
    id_exterieur   INT NOT NULL REFERENCES equipes,
    buts_domicile  INT NOT NULL,
    buts_exterieur INT NOT NULL,
    stade          VARCHAR(80),
    en_direct      BOOLEAN NOT NULL
);

\copy equipes      FROM '/data/prepare/equipes.csv'      CSV HEADER
\copy types_action FROM '/data/prepare/types_action.csv' CSV HEADER
\copy matchs       FROM '/data/prepare/matchs.csv'       CSV HEADER

SELECT 'equipes' AS table_source, COUNT(*) FROM equipes
UNION ALL SELECT 'types_action', COUNT(*) FROM types_action
UNION ALL SELECT 'matchs', COUNT(*) FROM matchs;

SELECT m.coup_envoi, d.nom AS domicile, e.nom AS exterieur, m.phase
FROM matchs m JOIN equipes d ON d.id_equipe = m.id_domicile
              JOIN equipes e ON e.id_equipe = m.id_exterieur
WHERE m.en_direct;

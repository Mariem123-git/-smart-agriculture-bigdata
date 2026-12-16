-- Tables du membre C (MySQL 8). Relançable sans erreur.
-- A integrer par le membre A dans restitution/sql/schema.sql.

CREATE TABLE IF NOT EXISTS predictions_et0 (
  region_id            VARCHAR(100) NOT NULL,
  `date`               DATE         NOT NULL,   -- jour J observe
  date_cible           DATE         NOT NULL,   -- jour J+1 predit
  et0_jour             DOUBLE,
  et0_predit_j_plus_1  DOUBLE       NOT NULL,
  modele               VARCHAR(100) NOT NULL,
  pred_ts              DATETIME(3),             -- UTC
  latence_s            DOUBLE,
  et0_reel             DOUBLE,                  -- rempli apres coup
  erreur               DOUBLE,                  -- predit - reel
  PRIMARY KEY (region_id, date_cible, modele)
);

CREATE TABLE IF NOT EXISTS metriques_modele (
  modele            VARCHAR(100) NOT NULL,
  periode           VARCHAR(30)  NOT NULL,
  n                 INT,
  mae               DOUBLE,
  rmse              DOUBLE,
  r2                DOUBLE,
  biais             DOUBLE,
  mae_persistance   DOUBLE,
  rmse_persistance  DOUBLE,
  PRIMARY KEY (modele, periode)
);

-- Suivi des snapshots HDFS deja importes (reprise sans doublon)
CREATE TABLE IF NOT EXISTS imports_snapshots (
  snapshot    VARCHAR(100) NOT NULL,
  signature   CHAR(64)     NOT NULL,            -- empreinte des fichiers Parquet
  n_lignes    INT          NOT NULL,
  importe_le  TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (snapshot, signature)
);

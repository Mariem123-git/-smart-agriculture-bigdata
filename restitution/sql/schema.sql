-- Tables Batch (membre A). Les tables predictions/metriques sont dans schema_predictions.sql.

CREATE TABLE IF NOT EXISTS et0_journalier (
    region_id VARCHAR(100) NOT NULL,
    date DATE NOT NULL,
    et0_jour_mm DOUBLE NOT NULL,
    PRIMARY KEY (region_id, date)
);

CREATE TABLE IF NOT EXISTS et0_mensuel (
    region_id VARCHAR(100) NOT NULL,
    year INT NOT NULL,
    month INT NOT NULL,
    et0_moyen DOUBLE NOT NULL,
    PRIMARY KEY (region_id, year, month)
);

CREATE TABLE IF NOT EXISTS pluie_annuelle (
    region_id VARCHAR(100) NOT NULL,
    year INT NOT NULL,
    pluie_mm DOUBLE NOT NULL,
    PRIMARY KEY (region_id, year)
);

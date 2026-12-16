import os
from pathlib import Path

import pandas as pd
import mysql.connector

# Dossiers Parquet récupérés depuis HDFS
BASE = Path("data/restitution_batch")

DATASETS = {
    "et0_journalier": {
        "colonnes": ["region_id", "date", "et0_jour_mm"],
        "cles": ["region_id", "date"],
    },
    "et0_mensuel": {
        "colonnes": ["region_id", "year", "month", "et0_moyen"],
        "cles": ["region_id", "year", "month"],
    },
    "pluie_annuelle": {
        "colonnes": ["region_id", "year", "pluie_mm"],
        "cles": ["region_id", "year"],
    },
}


def lire_indicateur(nom):
    chemin = BASE / nom

    df = pd.read_parquet(chemin)

    colonnes = DATASETS[nom]["colonnes"]

    manquantes = [
        c for c in colonnes if c not in df.columns
    ]

    if manquantes:
        raise ValueError(
            f"{nom} : colonnes manquantes : {manquantes}"
        )

    df = df[colonnes].copy()

    if df.isnull().any().any():
        raise ValueError(
            f"{nom} contient des valeurs NULL"
        )

    cles = DATASETS[nom]["cles"]

    if df.duplicated(subset=cles).any():
        raise ValueError(
            f"{nom} contient des doublons"
        )

    if "date" in df.columns:
        df["date"] = pd.to_datetime(
            df["date"]
        ).dt.date

    print(f"{nom} : {len(df)} lignes prêtes")

    return df


def charger_mysql(connexion, nom, df):
    colonnes = DATASETS[nom]["colonnes"]
    cles = DATASETS[nom]["cles"]

    champs = ", ".join(f"`{c}`" for c in colonnes)
    placeholders = ", ".join(["%s"] * len(colonnes))

    mises_a_jour = ", ".join(
        f"`{c}` = VALUES(`{c}`)"
        for c in colonnes
        if c not in cles
    )

    requete = f"""
        INSERT INTO `{nom}` ({champs})
        VALUES ({placeholders})
        ON DUPLICATE KEY UPDATE
        {mises_a_jour}
    """

    valeurs = list(
        df.itertuples(index=False, name=None)
    )

    curseur = connexion.cursor()

    try:
        curseur.executemany(requete, valeurs)
        connexion.commit()

        print(f"{nom} : {len(valeurs)} lignes traitées")

    except Exception:
        connexion.rollback()
        raise

    finally:
        curseur.close()


def main():
    print("===== RESTITUTION BATCH =====")

    donnees = {}

    for nom in DATASETS:
        donnees[nom] = lire_indicateur(nom)

    # Permet de terminer la préparation
    # même si MySQL n'est pas encore disponible.
    if os.getenv("PREPARE_ONLY") == "1":
        print("Préparation terminée, sans chargement MySQL.")
        return

    connexion = mysql.connector.connect(
        host=os.getenv("MYSQL_HOST", "localhost"),
        port=int(os.getenv("MYSQL_PORT", "3306")),
        user=os.getenv("MYSQL_USER", "agrimaroc"),
        password=os.environ["MYSQL_PASSWORD"],
        database=os.getenv("MYSQL_DATABASE", "agrimaroc"),
    )

    try:
        for nom, df in donnees.items():
            charger_mysql(connexion, nom, df)
    finally:
        connexion.close()

    print("===== CHARGEMENT TERMINE =====")


if __name__ == "__main__":
    main()
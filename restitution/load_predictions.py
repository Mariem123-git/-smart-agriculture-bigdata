"""Restitution (membre C) - charge les predictions ET0 J+1 et les metriques dans MySQL.

Sources :
  --source csv      (defaut) les CSV versionnes de docs/preuves_lot4
  --source hdfs     les snapshots Parquet du lot 4, lus via le conteneur namenode
  --source parquet  un dossier local contenant des snapshots (batch_XXXXX/...)

Relancable : les insertions sont des UPSERT, les snapshots deja importes sont
ignores, et chaque import est une transaction.

Exemples (depuis la racine du depot) :
  python restitution/load_predictions.py
  python restitution/load_predictions.py --source hdfs --watch 30
"""
import argparse
import csv
import hashlib
import os
import subprocess
import sys
import tempfile
import time
from datetime import date, datetime, timezone
from pathlib import Path

import pymysql

try:
    from dotenv import load_dotenv
except ImportError:  # facultatif : les variables d'environnement suffisent
    load_dotenv = None

ROOT = Path(__file__).resolve().parents[1]
PREUVES = ROOT / "docs" / "preuves_lot4"
SCHEMA = Path(__file__).resolve().parent / "sql" / "schema_predictions.sql"

UPSERT_PRED = """
INSERT INTO predictions_et0
  (region_id, `date`, date_cible, et0_jour, et0_predit_j_plus_1, modele, pred_ts, latence_s)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s) AS nouv
ON DUPLICATE KEY UPDATE
  `date` = nouv.`date`,
  et0_jour = nouv.et0_jour,
  et0_predit_j_plus_1 = nouv.et0_predit_j_plus_1,
  pred_ts = nouv.pred_ts,
  latence_s = nouv.latence_s,
  erreur = nouv.et0_predit_j_plus_1 - predictions_et0.et0_reel
"""

UPDATE_REEL = """
UPDATE predictions_et0
SET et0_reel = %s, erreur = et0_predit_j_plus_1 - %s
WHERE region_id = %s AND date_cible = %s AND modele = %s
"""

METRIQUES = ["n", "mae", "rmse", "r2", "biais", "mae_persistance", "rmse_persistance"]


# ------------------------------------------------------------------ conversions
def nombre(v):
    """Cellule vide ou NaN -> NULL."""
    if v is None or (isinstance(v, str) and not v.strip()):
        return None
    x = float(v)
    return None if x != x else x


def jour(v):
    return v if isinstance(v, date) else date.fromisoformat(v)


def horodatage(v):
    """Texte ISO ou datetime -> datetime UTC sans fuseau (colonne DATETIME)."""
    if v is None or v == "":
        return None
    if isinstance(v, str):
        v = datetime.fromisoformat(v.replace("Z", "+00:00"))
    if v.tzinfo:
        v = v.astimezone(timezone.utc).replace(tzinfo=None)
    return v


def ligne_prediction(r):
    if not r["region_id"] or not r["modele"] or nombre(r["et0_predit_j_plus_1"]) is None:
        raise ValueError(f"Ligne incomplete : {r}")
    return (r["region_id"], jour(r["date"]), jour(r["date_cible"]), nombre(r["et0_jour"]),
            nombre(r["et0_predit_j_plus_1"]), r["modele"], horodatage(r["pred_ts"]),
            nombre(r["latence_s"]))


def lire_csv(path):
    with path.open(newline="", encoding="utf-8-sig") as f:
        return list(csv.DictReader(f))


# ------------------------------------------------------------------------ MySQL
def connecter():
    if load_dotenv:
        load_dotenv(ROOT / "infra" / ".env")
        load_dotenv(ROOT / ".env")
    mot_de_passe = os.getenv("MYSQL_PASSWORD")
    if not mot_de_passe:
        sys.exit("MYSQL_PASSWORD absent (variable d'environnement ou infra/.env)")
    return pymysql.connect(
        host=os.getenv("MYSQL_HOST", "127.0.0.1"),
        port=int(os.getenv("MYSQL_PORT", "3307")),
        user=os.getenv("MYSQL_USER", "agrimaroc"),
        password=mot_de_passe,
        database=os.getenv("MYSQL_DATABASE", "agrimaroc"),
        charset="utf8mb4",
        autocommit=False,
    )


def creer_tables(cnx):
    lignes = [l for l in SCHEMA.read_text(encoding="utf-8").splitlines()
              if not l.lstrip().startswith("--")]
    sql = "\n".join(l.split("--")[0] for l in lignes)
    with cnx.cursor() as cur:
        for instruction in filter(str.strip, sql.split(";")):
            cur.execute(instruction)


# -------------------------------------------------------------------------- CSV
def importer_csv(cnx):
    lignes = [ligne_prediction(r) for r in lire_csv(PREUVES / "predictions_et0.csv")]
    with cnx.cursor() as cur:
        cur.executemany(UPSERT_PRED, lignes)
    print(f"Predictions traitees (CSV) : {len(lignes)}")


def importer_evaluation(cnx, modele, periode):
    """Valeurs reelles et metriques, connues seulement apres l'inference."""
    reels = [(nombre(r["et0_reel"]), nombre(r["et0_reel"]), r["region_id"],
              jour(r["date_cible"]), modele)
             for r in lire_csv(PREUVES / "comparaison_reel.csv")]
    m = lire_csv(PREUVES / "metriques_globales.csv")[0]
    valeurs = [modele, periode, int(m["n"])] + [nombre(m[c]) for c in METRIQUES[1:]]
    colonnes = ", ".join(["modele", "periode"] + METRIQUES)
    maj = ", ".join(f"{c} = nouv.{c}" for c in METRIQUES)
    with cnx.cursor() as cur:
        cur.executemany(UPDATE_REEL, reels)
        cur.execute(f"INSERT INTO metriques_modele ({colonnes}) VALUES "
                    f"({', '.join(['%s'] * len(valeurs))}) AS nouv "
                    f"ON DUPLICATE KEY UPDATE {maj}", valeurs)
    print(f"Evaluation appliquee : {len(reels)} valeurs reelles, metriques {modele}/{periode}")


# -------------------------------------------------------------- snapshots Parquet
def signature(noms):
    return hashlib.sha256("\n".join(sorted(noms)).encode()).hexdigest()


def docker(*args):
    res = subprocess.run(["docker", *args], capture_output=True, text=True)
    if res.returncode:
        raise RuntimeError(f"docker {' '.join(args)}\n{res.stderr.strip()}")
    return res.stdout


def snapshots_hdfs(base):
    """{nom: signature} des snapshots complets (_SUCCESS), dossiers _tmp_* exclus."""
    sortie = docker("exec", "hadoop-namenode", "hdfs", "dfs", "-ls", "-R", base)
    fichiers = {}
    for ligne in sortie.splitlines():
        chemin = ligne.split()[-1] if ligne.startswith("-") else ""
        if chemin.startswith(base + "/"):
            parties = chemin[len(base) + 1:].split("/")
            if len(parties) == 2 and not parties[0].startswith("_"):
                fichiers.setdefault(parties[0], []).append(parties[1])
    return {nom: signature(f) for nom, f in fichiers.items() if "_SUCCESS" in f}


def telecharger(base, nom, dossier):
    distant = f"/tmp/restitution_{os.getpid()}_{nom}"
    try:
        docker("exec", "hadoop-namenode", "hdfs", "dfs", "-get", f"{base}/{nom}", distant)
        docker("cp", f"hadoop-namenode:{distant}", str(Path(dossier) / nom))
    finally:
        subprocess.run(["docker", "exec", "hadoop-namenode", "rm", "-rf", distant],
                       capture_output=True)
    return Path(dossier) / nom


def snapshots_locaux(dossier):
    return {p.name: signature([f.name for f in p.iterdir() if not f.name.startswith(".")])
            for p in Path(dossier).iterdir()
            if p.is_dir() and not p.name.startswith("_") and (p / "_SUCCESS").exists()}


def lire_parquet(dossier):
    import pyarrow.parquet as pq
    lignes = []
    for fichier in sorted(Path(dossier).glob("*.parquet")):
        lignes += [ligne_prediction(r) for r in pq.read_table(fichier).to_pylist()]
    return lignes


def synchroniser(cnx, disponibles, obtenir):
    """Importe les snapshots nouveaux, une transaction par snapshot."""
    with cnx.cursor() as cur:
        cur.execute("SELECT snapshot, signature FROM imports_snapshots")
        faits = set(cur.fetchall())
    cnx.commit()
    nouveaux = sorted((n, s) for n, s in disponibles.items() if (n, s) not in faits)
    for nom, sig in nouveaux:
        lignes = lire_parquet(obtenir(nom))
        try:
            with cnx.cursor() as cur:
                if lignes:
                    cur.executemany(UPSERT_PRED, lignes)
                cur.execute("INSERT INTO imports_snapshots (snapshot, signature, n_lignes) "
                            "VALUES (%s, %s, %s)", (nom, sig, len(lignes)))
            cnx.commit()     # marque "traite" seulement si tout a reussi
        except Exception:
            cnx.rollback()
            raise
        print(f"{nom} : {len(lignes)} predictions importees")
    return len(nouveaux)


# ------------------------------------------------------------------------- main
def main():
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--source", choices=["csv", "hdfs", "parquet"], default="csv")
    p.add_argument("--hdfs-dir", default="/data/meteo/prediction_lot4/snapshots")
    p.add_argument("--parquet-dir", help="Obligatoire avec --source parquet")
    p.add_argument("--modele", default="model_et0")
    p.add_argument("--periode", default="2025-01")
    p.add_argument("--watch", type=int, default=0,
                   help="Resynchronise toutes les N secondes (hdfs/parquet), Ctrl+C pour arreter")
    args = p.parse_args()
    if args.source == "parquet" and not args.parquet_dir:
        p.error("--parquet-dir est obligatoire avec --source parquet")

    cnx = connecter()
    try:
        creer_tables(cnx)
        if args.source == "csv":
            importer_csv(cnx)
            importer_evaluation(cnx, args.modele, args.periode)
            cnx.commit()
        else:
            while True:
                with tempfile.TemporaryDirectory() as tmp:
                    if args.source == "hdfs":
                        n = synchroniser(cnx, snapshots_hdfs(args.hdfs_dir),
                                         lambda nom: telecharger(args.hdfs_dir, nom, tmp))
                    else:
                        n = synchroniser(cnx, snapshots_locaux(args.parquet_dir),
                                         lambda nom: Path(args.parquet_dir) / nom)
                if n:        # rattache les valeurs reelles deja connues
                    importer_evaluation(cnx, args.modele, args.periode)
                    cnx.commit()
                else:
                    print("Aucun nouveau snapshot")
                if not args.watch:
                    break
                time.sleep(args.watch)
    except KeyboardInterrupt:
        print("Arret demande")
    finally:
        cnx.close()


if __name__ == "__main__":
    main()

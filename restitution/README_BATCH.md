# Restitution Batch - Membre B

## Objectif
Charger les indicateurs meteorologiques Batch depuis HDFS vers MySQL.

## Sources HDFS
- /data/meteo/indicators/et0_journalier
- /data/meteo/indicators/et0_mensuel
- /data/meteo/indicators/pluie_annuelle

## Resultats prepares
- ET0 journaliere : 200900 lignes
- ET0 mensuelle : 6600 lignes
- Pluie annuelle : 550 lignes
- Total : 208050 lignes

## Installation
python -m pip install -r restitution/requirements_batch.txt

## Preparation sans MySQL
Exporter les trois dossiers Parquet depuis HDFS vers data/restitution_batch/.

PowerShell :
$env:PREPARE_ONLY="1"
python restitution/load_batch.py

## Chargement dans MySQL
Les tables doivent etre creees par le membre A.

Variables necessaires :
MYSQL_HOST
MYSQL_PORT
MYSQL_USER
MYSQL_PASSWORD
MYSQL_DATABASE

PowerShell :
Remove-Item Env:PREPARE_ONLY -ErrorAction SilentlyContinue
python restitution/load_batch.py

## Particularites
- Validation des colonnes.
- Detection des valeurs NULL.
- Detection des doublons.
- Insertion avec ON DUPLICATE KEY UPDATE.
- Donnees Parquet locales non publiees sur GitHub.

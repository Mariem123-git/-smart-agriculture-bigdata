#!/bin/bash
# Lot 2 : reglage des hyperparametres. A lancer depuis la racine du repo, apres ml/run_prepare_dataset.sh.
# Variables optionnelles : N_ITER=15 (essais par famille), FAMILIES=random_forest,gbt
# Ne touche PAS a /data/meteo/ml/model_et0 : le modele regle est ecrit dans model_et0_tuned.
set -e
export MSYS_NO_PATHCONV=1
N_ITER=${N_ITER:-15}
FAMILIES=${FAMILIES:-random_forest,gbt}

docker exec hadoop-namenode hdfs dfs -ls /data/meteo/ml/dataset_journalier

for c in spark-master spark-worker1 spark-worker2; do
  docker exec -u root $c bash -c 'python3 -c "import numpy" 2>/dev/null || python3 -m pip install -q numpy || pip install -q numpy' || true
done

docker cp ml/tune_model.py spark-master:/tmp/tune_model.py
docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.hadoop.dfs.replication=2 \
  --conf spark.sql.shuffle.partitions=16 \
  /tmp/tune_model.py --n-iter "$N_ITER" --families "$FAMILIES" 2>&1 | grep -v -E " (INFO|WARN) " | tee ml/models/tuning_log.txt

docker exec hadoop-namenode hdfs dfs -ls /data/meteo/ml
echo "Journal enregistre dans ml/models/tuning_log.txt"

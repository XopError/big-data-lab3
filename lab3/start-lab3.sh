#!/usr/bin/env bash
set -euo pipefail

HDFS_ROOT="/home/hadoop/hdfs"
NAME_DIR="${HDFS_ROOT}/name"
DATA_DIR="${HDFS_ROOT}/data"

mkdir -p "${NAME_DIR}" "${DATA_DIR}" "${HDFS_ROOT}/tmp"

# Форматируем NameNode только если HDFS ещё пустой
if [ ! -f "${NAME_DIR}/current/VERSION" ]; then
    echo "[INFO] Formatting NameNode..."
    hdfs namenode -format -nonInteractive
else
    echo "[INFO] NameNode already formatted, skipping format."
fi

echo "[INFO] Starting NameNode..."
hdfs --daemon start namenode || true

echo "[INFO] Starting DataNode..."
hdfs --daemon start datanode || true

echo "[INFO] Waiting for HDFS..."
for i in $(seq 1 90); do
    if hdfs dfsadmin -report 2>/dev/null | grep -q "Live datanodes (1)"; then
        echo "[INFO] HDFS is ready."
        break
    fi
    sleep 2
done

if ! hdfs dfsadmin -report 2>/dev/null | grep -q "Live datanodes (1)"; then
    echo "[ERROR] HDFS did not become ready in time."
    hdfs dfsadmin -report || true
    exit 1
fi

hdfs dfs -mkdir -p /lab3/archive /lab3/data

echo "[READY] HDFS is running and ready at hdfs://localhost:9000"

# Держим контейнер живым
tail -f /dev/null

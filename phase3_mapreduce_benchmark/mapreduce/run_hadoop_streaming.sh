#!/usr/bin/env bash
# ==============================================================================
# Phase 3A: Hadoop Streaming MapReduce Benchmark Runner
# Runs mapper.py + combiner.py + reducer.py across 10%, 25%, 50%, 100% slices
# and saves raw terminal logs + wall-clock timings to ../logs/
# ==============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LOG_DIR="${SCRIPT_DIR}/../logs"
mkdir -p "${LOG_DIR}"

# Locate Hadoop Streaming JAR (supports Colab /usr/local/hadoop or custom HADOOP_HOME)
HADOOP_HOME="${HADOOP_HOME:-/usr/local/hadoop}"
STREAMING_JAR=$(find "${HADOOP_HOME}/share/hadoop/tools/lib/" -name "hadoop-streaming-*.jar" | head -n 1)

if [[ -z "${STREAMING_JAR}" ]]; then
  echo "ERROR: Could not find hadoop-streaming-*.jar under ${HADOOP_HOME}/share/hadoop/tools/lib/"
  exit 1
fi

# Path to benchmark CSVs (Colab Drive default; override via DATA_DIR env var)
DATA_DIR="${DATA_DIR:-/content/drive/MyDrive/BDA_Montgomery_Data}"
TIMING_CSV="${LOG_DIR}/mapreduce_timings.csv"
echo "slice,rows,wall_time_sec" > "${TIMING_CSV}"

hdfs dfs -mkdir -p /bda-montgomery-911/benchmarks
hdfs dfs -mkdir -p /bda-montgomery-911/mr_output

for SLICE in 10pct 25pct 50pct 100pct; do
  LOCAL_CSV="${DATA_DIR}/benchmarks/911_bench_${SLICE}.csv"
  HDFS_IN="/bda-montgomery-911/benchmarks/911_bench_${SLICE}.csv"
  HDFS_OUT="/bda-montgomery-911/mr_output/bench_${SLICE}"
  RUN_LOG="${LOG_DIR}/mr_${SLICE}.log"

  echo "=== Uploading ${SLICE} slice to HDFS ==="
  hdfs dfs -put -f "${LOCAL_CSV}" "${HDFS_IN}"
  hdfs dfs -rm -r -f "${HDFS_OUT}" >/dev/null 2>&1 || true

  ROW_COUNT=$(($(wc -l < "${LOCAL_CSV}") - 1))
  echo "=== Running Hadoop Streaming on ${SLICE} (${ROW_COUNT} rows) ==="

  START_TS=$(date +%s.%N)
  hadoop jar "${STREAMING_JAR}" \
    -D mapreduce.job.reduces=1 \
    -files "${SCRIPT_DIR}/mapper.py,${SCRIPT_DIR}/combiner.py,${SCRIPT_DIR}/reducer.py" \
    -mapper "python3 mapper.py" \
    -combiner "python3 combiner.py" \
    -reducer "python3 reducer.py" \
    -input "${HDFS_IN}" \
    -output "${HDFS_OUT}" 2>&1 | tee "${RUN_LOG}"
  END_TS=$(date +%s.%N)

  ELAPSED=$(python3 -c "print(f'{${END_TS} - ${START_TS}:.3f}')")
  echo "${SLICE},${ROW_COUNT},${ELAPSED}" >> "${TIMING_CSV}"
  echo ">>> ${SLICE} finished in ${ELAPSED}s"

  # Save reducer output sample
  hdfs dfs -cat "${HDFS_OUT}/part-00000" | head -n 20 > "${LOG_DIR}/mr_output_top20_${SLICE}.txt"
done

echo "=== All 4 slices completed! Timings saved to ${TIMING_CSV} ==="
cat "${TIMING_CSV}"
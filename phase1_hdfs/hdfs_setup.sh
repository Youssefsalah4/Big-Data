# 1. Create the layered HDFS directory structure
hdfs dfs -mkdir -p /bda-montgomery-911/raw
hdfs dfs -mkdir -p /bda-montgomery-911/cleaned
hdfs dfs -mkdir -p /bda-montgomery-911/benchmarks
hdfs dfs -mkdir -p /bda-montgomery-911/mr_output

# 2. Upload the raw 911.csv dataset to HDFS
hdfs dfs -put -f data/raw/911.csv /bda-montgomery-911/raw/

# 3. Verify file size, permissions, and directory tree (save output for report)
hdfs dfs -ls -h -R /bda-montgomery-911

# 4. Inspect HDFS block distribution & replication factor (save output for report)
hdfs fsck /bda-montgomery-911/raw/911.csv -files -blocks -locations
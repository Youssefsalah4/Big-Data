# Big Data Analytics Final Project — Montgomery County 911 Emergency Calls

End-to-end distributed Big Data Analytics pipeline analyzing **663,522 emergency 911 dispatch records** from Montgomery County, Pennsylvania (2015–2020) using **HDFS, Apache Hadoop Streaming (MapReduce), PySpark (RDDs, DataFrames, Spark SQL), and PySpark MLlib**.

## Dataset
- **Name:** Emergency - 911 Calls (Montgomery County, PA)
- **Source:** [Kaggle — mchirico/montcoalert](https://www.kaggle.com/datasets/mchirico/montcoalert)
- **Local Staging Path:** Place the downloaded `911.csv` inside `data/raw/911.csv` (excluded from Git via `.gitignore`).

## Repository Structure
```text
bda-montgomery-911/
├── data/
│   ├── raw/                        # Place 911.csv here
│   ├── cleaned/                    # M2 cleaned Parquet/CSV mirror
│   ├── benchmarks/                 # M2 standardized 10%, 25%, 50%, 100% CSV slices
│   └── lookup/                     # Metadata lookup CSV for Spark SQL joins
├── phase1_hdfs/                    # M1: HDFS ingestion script, logs & Phase 1 draft
├── phase2_processing_eda/          # M2 & M3: PySpark cleaning + Spark SQL EDA notebooks
├── phase3_mapreduce_benchmark/     # M4 & M5: Hadoop Streaming scripts + 4-way benchmark
├── phase4_advanced_analytics/      # M6: PySpark MLlib classification pipeline
├── figures/                        # Exported PNG visualizations for the final report
└── report/                         # M7: Final 10–14 page PDF report
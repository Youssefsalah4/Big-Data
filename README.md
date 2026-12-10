# Big Data Analytics Final Project — Montgomery County 911 Emergency Calls

An end-to-end distributed Big Data Analytics pipeline analyzing **663,522 emergency 911 dispatch records** from Montgomery County, Pennsylvania (2015–2020) using **HDFS, Apache Hadoop Streaming (MapReduce), PySpark (RDDs, DataFrames, Spark SQL), and PySpark MLlib**.

---

## Dataset & Verified Pipeline Stats
- **Dataset Name:** Emergency - 911 Calls (Montgomery County, PA)
- **Source:** [Kaggle — mchirico/montcoalert](https://www.google.com/search?q=https%3A%2F%2Fwww.kaggle.com%2Fdatasets%2Fmchirico%2Fmontcoalert)
- **Raw Scale:** `663,522` records | `9` columns | `117.3 MB` (`123,024,590 bytes`)
- **HDFS Verification:** Stored at `/bda-montgomery-911/raw/911.csv` (`1` validated 128 MB block, `replication=1`, status: `HEALTHY`)
- **Cleaned Scale (Phase 2A):** `662,712` records (`240` exact duplicates removed, `570` out-of-state GPS outliers removed, `80,199` missing ZIPs & `293` missing townships imputed as `UNKNOWN`)
- **Standardized Benchmark Slices:** `10%` (`66,462`), `25%` (`166,079`), `50%` (`332,312`), `100%` (`662,712`)

---

## Project Progress
| Phase | Deliverable | Owner | Status |
| :--- | :--- | :--- | :--- |
| **Phase 1** | Problem Definition, Five Vs, HDFS Setup & Verification Logs | M1 | Completed |
| **Phase 2A** | PySpark Data Cleaning, Feature Engineering & Benchmark Exports | M1 / M2 | Completed |
| **Phase 2B** | Spark SQL EDA (Joins, Aggregations, Stats) & Python Visualizations | M3 | Completed |
| **Phase 3A** | Hadoop Streaming MapReduce (`mapper.py`, `combiner.py`, `reducer.py`) | M4 | Completed |
| **Phase 3B** | 4-Way Performance Comparison (Pandas, MapReduce, RDD, DataFrame) | M5 | In Progress |
| **Phase 4** | Advanced Analytics — PySpark MLlib Classification Pipeline | M6 | In Progress |
| **Report** | Insights, Recommendations & 10–14 Page Final PDF | M7 | In Progress |

---

## Repository Structure
```text
big-data/
├── README.md                                  # Project overview, setup & team workflow
├── requirements.txt                           # Python dependencies
├── .gitignore                                 # Excludes raw/cleaned data & local environments
├── data/
│   └── lookup/
│       └── department_metadata.csv            # Reference table for Phase 2B Spark SQL JOIN
├── phase1_hdfs/
│   ├── 00_hdfs_setup_colab.ipynb              # Executed Colab notebook spinning up HDFS
│   ├── hdfs_setup.sh                          # Standalone HDFS ingestion script
│   ├── phase1_draft.md                        # Phase 1 write-up (Problem, 5 Questions, 5 Vs, HDFS)
│   └── logs/
│       └── hdfs_verification.txt              # Verified hdfs dfs -ls, -du, and fsck logs
├── phase2_processing_eda/
│   ├── 01_cleaning_preprocessing.ipynb        # Executed PySpark cleaning & feature engineering
│   └── 02_eda_spark_sql.ipynb                 # [M3] Spark SQL EDA & visualizations
├── phase3_mapreduce_benchmark/
│   ├── mapreduce/
│   │   ├── mapper.py                          # [M4] Hadoop Streaming Mapper
│   │   ├── combiner.py                        # [M4] Hadoop Streaming Combiner
│   │   ├── reducer.py                         # [M4] Hadoop Streaming Reducer
│   │   └── run_hadoop_streaming.sh            # [M4] HDFS MapReduce execution script
│   ├── 03_benchmark_comparison.ipynb          # [M5] 4-way scalability & correctness benchmark
│   └── logs/                                  # [M4/M5] Raw terminal logs & timing CSVs
├── phase4_advanced_analytics/
│   └── 04_mllib_classification.ipynb          # [M6] PySpark MLlib models & evaluation
├── figures/                                   # [M3/M5/M6] Exported PNG charts for report
└── report/
    └── BDA_Final_Project_Report.pdf           # [M7] Final 10–14 page PDF report
```

---

## Team Workflow (Google Colab + Google Drive + GitHub)
1. **Shared Data Folder:** Open the shared Google Drive folder `BDA_Montgomery_Data` and click **Add shortcut to Drive** inside your `My Drive` so Colab can read `/content/drive/MyDrive/BDA_Montgomery_Data/` directly:
   - `cleaned/911_cleaned.parquet` — Use this for **Phase 2B (M3)** and **Phase 4 (M6)**.
   - `benchmarks/911_bench_{10pct,25pct,50pct,100pct}.csv` — Use these for **Phase 3 (M4 & M5)**.
   - `lookup/department_metadata.csv` — Use this for the **Spark SQL JOIN (M3)**.
2. **Notebook Rules (Required by Rubric):**
   - Always run **Restart & Run All** before downloading your `.ipynb` so all cell outputs are preserved.
   - Always end every PySpark notebook with `spark.stop()`.
   - Download your finished `.ipynb` from Colab, drop it into your assigned folder in your local repo clone, and push via Git.

---

## Locked Phase 3 Benchmark Specification (M4 & M5)
All four engines (**Pandas**, **Hadoop Streaming MapReduce**, **PySpark RDDs**, and **PySpark DataFrames / Spark SQL**) must execute the **exact same analytical task** across the 4 standardized CSV slices (`10%`, `25%`, `50%`, `100%`):
- **Task:** Group by `(twp, department)` and compute:
  1. `total_calls` (`COUNT`)
  2. `sum_hour` (`SUM` of `hour`)
  3. `avg_hour` (`AVG` of `hour`)
- **Sorting:** Sort descending by `total_calls`.
- **Combiner Rule (M4):** Emit `(hour, 1)` from `mapper.py`, sum both in `combiner.py`, and compute `sum_hour / total_calls` only in `reducer.py`.

---

## Local Setup & Execution Order
```bash
# 1. Clone the repository
git clone https://github.com/youssefsalah4/big-data.git
cd big-data

# 2. Install Python dependencies (if running locally)
python -m venv .venv
# Windows PowerShell: .venv\Scripts\Activate.ps1
# Linux / macOS:      source .venv/bin/activate
pip install -r requirements.txt
```

1. **Phase 1 (HDFS):** Run `phase1_hdfs/00_hdfs_setup_colab.ipynb` (or `bash phase1_hdfs/hdfs_setup.sh` on a local Hadoop node).
2. **Phase 2A (Cleaning):** Run `phase2_processing_eda/01_cleaning_preprocessing.ipynb`.
3. **Phase 2B (EDA):** Run `phase2_processing_eda/02_eda_spark_sql.ipynb`.
4. **Phase 3 (MapReduce & Benchmark):** Run `phase3_mapreduce_benchmark/mapreduce/run_hadoop_streaming.sh`, followed by `phase3_mapreduce_benchmark/03_benchmark_comparison.ipynb`.
5. **Phase 4 (MLlib):** Run `phase4_advanced_analytics/04_mllib_classification.ipynb`.
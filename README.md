# Distributed Analytics of Montgomery County 911 Emergency Calls

An end-to-end Big Data Analytics pipeline built with **Apache Hadoop (HDFS & Hadoop Streaming MapReduce)**, **PySpark (DataFrames, RDDs, Spark SQL, MLlib)**, and **Python** over **663,522** geo-tagged 911 emergency call records from Montgomery County, Pennsylvania (2015–2020).

- **Course:** Big Data Analytics
- **Instructor:** أحمد محمد مصطفى عباسي
- **Dataset:** [Emergency - 911 Calls (Montgomery County, PA) — Kaggle (`mchirico/montcoalert`)](https://www.kaggle.com/datasets/mchirico/montcoalert)
- **Final Report:** [`report/BDA_Final_Project_Report.pdf`](report/BDA_Final_Project_Report.pdf)

---

## Team Members

| # | Team Member | Student ID | Primary Role |
|---|---|---|---|
| **M1** | يوسف صلاح الدين عبد الستار | `2401246332` | Lead, HDFS & Cleaning |
| **M2** | أحمد سعيد عمر البكري | `2401244870` | Spark SQL EDA Analyst |
| **M3** | أحمد حسن يسري ياسر | `2401247411` | Visualizations & Storytelling |
| **M4** | أحمد عادل عبد الرؤوف عبد السميع | `2401245362` | Hadoop Streaming MapReduce |
| **M5** | احمد محمد علي | `2401241317` | 4-Way Performance Benchmark |
| **M6** | أحمد صبحي عبد الفتاح | `2401245110` | Spark MLlib Classification |
| **M7** | أحمد عبد الندير أحمد علي | `2401246803` | Insights & Report Lead |

---

## Project Architecture & Key Results

### Phase 1 — HDFS Ingestion & Storage Verification (`phase1_hdfs/`)
- Deployed a single-node pseudo-distributed **Apache Hadoop 3.3.6 (Java 11)** HDFS cluster on Google Colab.
- Ingested raw `911.csv` (**117.3 MB** / `123,024,590` bytes) into `/bda-montgomery-911/raw/911.csv`.
- Verified via `hdfs fsck`: **`HEALTHY`** status, **1 block** (`blk_1073741825_1001`) under 128 MB block size, replication factor 1, 0 missing/corrupt blocks.

### Phase 2A — PySpark Cleaning & Feature Engineering (`phase2_processing_eda/01_cleaning_preprocessing.ipynb`)
- **663,522** raw rows → **662,712** clean rows × 18 engineered columns exported to Snappy-compressed Parquet.
- Removed **240** exact duplicates (after dropping dummy column `e`) and **570** out-of-bounds GPS outliers (outside SE Pennsylvania).
- Imputed **80,199** missing ZIP codes and **293** missing townships as `UNKNOWN` to preserve valid call volume.
- Generated 4 standardized benchmark CSV slices (`10%`, `25%`, `50%`, `100%`, `seed=42`) and `department_metadata.csv`.

### Phase 2B — Spark SQL EDA & Visualizations (`phase2_processing_eda/`)
- **Department Mix (SQL JOIN with `department_metadata.csv`):**
  - **EMS:** `332,482` calls (`50.17%`) | **TRAFFIC:** `229,722` (`34.66%`) | **FIRE:** `100,508` (`15.17%`)
- **Daily Volume (1,694 days):** Mean `391.2` calls/day, Median `389`, Max `2,187` on `2018-03-02` (Winter Storm Riley).
- **Top Hotspots:** Townships led by Lower Merion (`55,463`, Traffic-led) and Abington (`39,927`, EMS-led); ZIP codes led by `19401` (`45,583`) and `19464` (`43,900`), with EMS leading all top 15 ZIP codes.
- **Top Drivers:** Vehicle Accident (`64.5%` of Traffic), Fire Alarm (`38.1%` of Fire), and Fall Victim / Respiratory / Cardiac Emergencies (`30.4%` combined of EMS).

### Phase 3 — 4-Way Performance & Scalability Benchmark (`phase3_mapreduce_benchmark/`)
Executed the exact same `(twp, department)` aggregation (`COUNT(*)`, `SUM(hour)`, `AVG(hour)`, sorted by `total_calls DESC`) across all 4 engines and 4 slices (`max_avg_hour_diff = 0.0` across Pandas, RDD, and DataFrame/SQL):

| Processing Engine | 10% (66.5K) | 25% (166.1K) | 50% (332.3K) | 100% (662.7K) |
|---|---:|---:|---:|---:|
| **Pandas (Single-Machine)** | `0.573 s` | `0.924 s` | `1.836 s` | `3.789 s` |
| **Hadoop Streaming MapReduce (HDFS)** | `10.370 s` | `10.371 s` | `11.422 s` | `11.817 s` |
| **PySpark RDD** | `10.230 s` | `1.450 s` | `1.946 s` | `3.638 s` |
| **PySpark DataFrame / Spark SQL** | `14.461 s` | `2.199 s` | `2.761 s` | `3.660 s` |

### Phase 4 — Spark MLlib Classification (`phase4_advanced_analytics/04_mllib_classification.ipynb`)
Predicted `department` (`EMS` / `TRAFFIC` / `FIRE`) using 8 non-leaky spatiotemporal features (`lat, lng, hour, day_of_week, month, is_weekend, twp, zip`) encoded into **257 features** via a Spark MLlib `Pipeline` (`529,993` train / `132,719` test rows, `seed=42`):

| Model | Accuracy | Weighted F1 | Weighted Precision | Weighted Recall | Train Time (s) |
|---|---:|---:|---:|---:|---:|
| Majority-Class Baseline (EMS) | `0.5017` | `0.3352` | `0.2517` | `0.5017` | — |
| **Decision Tree (Best Overall)** | **`0.5572`** | **`0.5015`** | `0.5645` | **`0.5572`** | `140.55 s` |
| Logistic Regression | `0.5431` | `0.4779` | `0.5544` | `0.5431` | `22.36 s` |
| Random Forest (25 trees) | `0.5339` | `0.4233` | **`0.6187`** | `0.5339` | `249.52 s` |

---

## Repository Structure

```text
big-data/
├── README.md
├── requirements.txt
├── .gitignore
├── data/
│   └── lookup/
│       └── department_metadata.csv
├── phase1_hdfs/
│   ├── 00_hdfs_setup_colab.ipynb
│   ├── hdfs_setup.sh
│   └── logs/
│       └── hdfs_verification.txt
├── phase2_processing_eda/
│   ├── 01_cleaning_preprocessing.ipynb
│   ├── 02_eda_spark_sql.ipynb
│   ├── 02b_visualizations.ipynb
│   └── fig1..fig6_*.png
├── phase3_mapreduce_benchmark/
│   ├── 03a_hadoop_mapreduce.ipynb
│   ├── 03_benchmark_comparison.ipynb
│   └── mapreduce/
│       ├── mapper.py
│       ├── combiner.py
│       ├── reducer.py
│       └── run_hadoop_streaming.sh
├── phase4_advanced_analytics/
│   └── 04_mllib_classification.ipynb
├── figures/
│   └── m6_mllib_*.png
└── report/
    └── BDA_Final_Project_Report.pdf
```

---

## Reproduction Instructions

1. **Install Python dependencies:**
   ```bash
   pip install -r requirements.txt
   ```
2. **Dataset & Google Drive Setup (Google Colab):**
   - Download `911.csv` from [Kaggle (`mchirico/montcoalert`)](https://www.kaggle.com/datasets/mchirico/montcoalert) or mount the shared `BDA_Montgomery_Data` folder at `/content/drive/MyDrive/BDA_Montgomery_Data`.
3. **Run Notebooks in Order:**
   - **Phase 1:** `phase1_hdfs/00_hdfs_setup_colab.ipynb` (sets up Hadoop 3.3.6 HDFS and ingests `911.csv`).
   - **Phase 2A:** `phase2_processing_eda/01_cleaning_preprocessing.ipynb` (outputs `911_cleaned.parquet` and 4 benchmark CSV slices).
   - **Phase 2B:** `phase2_processing_eda/02_eda_spark_sql.ipynb` and `02b_visualizations.ipynb`.
   - **Phase 3:** `phase3_mapreduce_benchmark/03a_hadoop_mapreduce.ipynb` (or `bash phase3_mapreduce_benchmark/mapreduce/run_hadoop_streaming.sh`) and `03_benchmark_comparison.ipynb`.
   - **Phase 4:** `phase4_advanced_analytics/04_mllib_classification.ipynb`.

> **Note:** Raw CSV/Parquet files are excluded from Git via `.gitignore`. All executed notebooks retain their full cell outputs and terminate cleanly with `spark.stop()`.
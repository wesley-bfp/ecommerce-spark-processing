# ⚡ High-Performance E-commerce Data Processing with PySpark

## 📌 Project Overview
This project simulates a **Big Data pipeline** typically found in large e-commerce environments. It uses **Apache PySpark** to ingest, process, and store large volumes of transaction data, demonstrating scalability and performance optimization techniques.

The script is designed to run on distributed clusters (like **Databricks** or **EMR**) but is configured here for local execution to demonstrate the logic.

## 🛠️ Tech Stack & Concepts
* **Processing Engine:** Apache PySpark (Spark SQL & DataFrame API)
* **Storage Format:** Parquet (Columnar Storage)
* **Optimization:** Data Partitioning (by Year/Month)
* **Architecture:** Medallion Architecture (Bronze -> Silver -> Gold simulation)

## 🏗️ Pipeline Logic (`etl_job.py`)

1.  **Ingestion:** Generates synthetic high-volume sales records locally to simulate production logs.
2.  **Transformation (Silver Layer):**
    * Casting and timestamp normalization.
    * Data enrichment (Adding processing timestamps).
    * **Partitioning logic:** Prepares data to be stored physically separated by Date (`partition_date=YYYY-MM-DD`) to optimize future read queries.
3.  **Aggregation (Gold Layer):**
    * Calculates revenue, average ticket, and transaction count by Category and Payment Method.
    * Ready for BI consumption.

## 🚀 How to Run

1.  **Clone the repository:**
    ```bash
    git clone [https://github.com/YOUR-USERNAME/ecommerce-spark-processing.git](https://github.com/YOUR-USERNAME/ecommerce-spark-processing.git)
    ```

2.  **Install dependencies:**
    *(Requires Java 8/11 installed)*
    ```bash
    pip install -r requirements.txt
    ```

3.  **Run the Spark Job:**
    ```bash
    python etl_job.py
    ```

## 📈 Output Structure
After execution, the `data_lake` folder is created with:
* `silver/transactions`: Partitioned Parquet files (optimized).
* `gold/sales_metrics`: Consolidated Parquet file ready for BI tools.

---
*Developed by Wesley Bomfim - [LinkedIn Profile](https://www.linkedin.com/in/wesley-bomfim-181401298)*

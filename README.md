#  Predictive Maintenance Platform

An end-to-end **Data Engineering and Machine Learning Platform** that processes historical and real-time industrial sensor data to predict equipment failures and provide operational analytics through interactive dashboards.

---

# 📌 Project Overview

This project simulates a production-grade **Predictive Maintenance Platform** using modern Data Engineering technologies and the **Medallion Lakehouse Architecture**.

The platform combines **Batch Processing** and **Streaming Processing** to ingest, process, store, analyze, and visualize industrial telemetry data while performing real-time machine learning inference.

The primary objective is to demonstrate how modern data platforms are built in industry using scalable, maintainable, and production-oriented architecture.

---

#  Features

## Batch Data Pipeline

* Incremental ingestion from PostgreSQL
* Batch ingestion of telemetry data from Kafka
* Bronze, Silver, and Gold Medallion architecture
* Apache Iceberg Lakehouse
* Metadata-driven incremental processing
* Data validation and quality checks
* Invalid record quarantine
* Automatic metadata tracking

---

## Streaming Data Pipeline

* Real-time sensor simulator
* Apache Kafka messaging
* Spark Structured Streaming
* Real-time feature engineering
* Random Forest inference
* Failure probability prediction
* Prediction storage in ClickHouse

---

## Analytics Layer

Business-ready Gold tables including:

* Maintenance Summary
* Failure Summary
* Machine Health
* Component Statistics
* Model Statistics
* Sensor Statistics
* Daily Statistics

---

## Dashboard

Interactive Grafana dashboards powered by ClickHouse.

Examples include:

* Machine Health Overview
* Failure Trends
* Sensor Statistics
* Component Analysis
* Real-Time Predictions

---

#  Architecture

![alt text](docs/Arch.png)


---

#  Why Medallion Architecture?

The Medallion Architecture was selected because it provides a clear separation between different stages of data processing.

### Bronze Layer

* Raw immutable data
* Stores original records
* Supports replay and auditing

### Silver Layer

* Cleans and validates data
* Removes duplicates
* Joins multiple datasets
* Creates integrated datasets

### Gold Layer

* Business-ready analytics
* Aggregated metrics
* Dashboard-ready datasets
* Optimized for reporting

Benefits:

* Better maintainability
* Easier debugging
* Incremental processing
* Scalable architecture
* Industry best practice

---

# 🛠 Technology Stack

| Category               | Technology                           |
| ---------------------- | ------------------------------------ |
| Programming            | Python                               |
| Batch Processing       | Apache Spark                         |
| Streaming              | Spark Structured Streaming           |
| Messaging              | Apache Kafka                         |
| Lakehouse              | Apache Iceberg                       |
| Object Storage         | MinIO (S3-Compatible Object Storage) |
| OLTP Database          | PostgreSQL                           |
| OLAP Database          | ClickHouse                           |
| Dashboard              | Grafana                              |
| Workflow Orchestration | Apache Airflow                       |
| Containerization       | Docker Compose                       |
| Machine Learning       | Scikit-Learn                         |

---

#  Dataset

This project uses the **Microsoft Azure Predictive Maintenance Dataset**.

https://www.kaggle.com/datasets/arnabbiswas1/microsoft-azure-predictive-maintenance
The dataset contains:

* Machine metadata
* Sensor telemetry
* Maintenance history
* Failure history

---

#  Machine Learning

The platform uses a **Random Forest Classifier** to predict equipment failures.

Feature engineering includes:

* Sensor readings
* Rolling averages
* Rolling standard deviations
* Delta features
* Date and time features
* Machine metadata

Output:

* Failure prediction
* Failure probability

Saved model:

```
pipeline.pkl
```

---

#  Batch Pipeline

## Bronze Layer

Purpose:

Store immutable raw data.

Sources:

* PostgreSQL
* Kafka

Features:

* Incremental loading
* Iceberg tables
* Metadata enrichment
* Source tracking
* Partitioned storage

---

## Silver Layer

Purpose:

Create a clean and integrated dataset.

Features:

* Data validation
* Duplicate detection
* Invalid record quarantine
* Machine enrichment
* Maintenance integration
* Failure integration
* Incremental processing

---

## Gold Layer

Purpose:

Generate business-ready analytical datasets.

Generated tables:

* maintenance_summary
* failure_summary
* machine_health
* model_statistics
* component_statistics
* sensor_statistics
* daily_statistics

These tables are exported to ClickHouse for dashboard visualization.

---

#  Streaming Pipeline

Pipeline flow:

```
Sensor Simulator
        │
        ▼
Apache Kafka
        │
        ▼
Spark Structured Streaming
        │
        ▼
Feature Engineering
        │
        ▼
Random Forest Model
        │
        ▼
Failure Prediction
        │
        ▼
ClickHouse
        │
        ▼
Grafana
```

---

#  Data Quality

Implemented validation includes:

* Required column validation
* Null checks
* Duplicate detection
* Invalid record quarantine
* Metadata tracking

---

#  Metadata Tracking

Every pipeline automatically tracks:

* ingestion_time
* source_system
* pipeline_run_id

The ETL metadata table stores:

* Last successful run
* Last processed timestamp
* Rows processed
* Pipeline execution history

---

#  Workflow Orchestration

Apache Airflow orchestrates the complete batch workflow.

Pipeline order:

```
Bronze
   │
   ▼
Silver
   │
   ▼
Gold
```

Features:

* Scheduled execution
* Retry policy
* Email notifications
* Dependency management

---

#  Dashboards

* Analytical Dashboard:
![alt text](<Screenshot 2026-07-11 164423.png>)
![alt text](docs/Analytical%20Dashboard.png)

* Machine Health
![alt text](docs/MachineHealth.png)

* Execusive Dashboard:
![alt text](docs/Execusive.png)

and other dashboards:



# ▶️ Running the Project

Start the infrastructure:

```bash
docker compose -f docker-compose.shared.yml -f docker-compose.core.yml -f docker-compose.ingestion.yml -f docker-compose.mlops.yml up -d

```

Run the Batch Pipeline:
Run it form Airflow UI DAG
Or
Run the bronze layer:
inside opt/spark/apps/batch 
```bash
/opt/spark/bin/spark-submit \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.4.3,org.apache.hadoop:hadoop-aws:3.3.4,org.postgresql:postgresql:42.6.0 \
  run_bronze.py
```
Run the Silver layer layer:
inside opt/spark/apps/batch
```bash
/opt/spark/bin/spark-submit \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.4.3,org.apache.hadoop:hadoop-aws:3.3.4,org.postgresql:postgresql:42.6.0 \
  run_silver.py
```
Run the Gold layer:
inside opt/spark/apps/batch
```bash
/opt/spark/bin/spark-submit \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.4.3,org.apache.hadoop:hadoop-aws:3.3.4,org.postgresql:postgresql:42.6.0 \
  run_gold.py
```


Run Stream Pipeline:
inside opt/spark/apps/streaming 
Run
```bash
/opt/spark/bin/spark-submit \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.4.3,org.apache.hadoop:hadoop-aws:3.3.4 \
  stream_pipeline.py
```


Access the services:

## Access the Services

| Service                           | URL / Connection                                                 |
| --------------------------------- | ---------------------------------------------------------------- |
| Kafka UI                          | http://localhost:8080                                            |
| Spark Master UI                   | http://localhost:8081                                            |
| Spark Worker UI                   | http://localhost:8082                                            |
| Airflow                           | http://localhost:8085                                            |
| Grafana                           | http://localhost:3000                                            |
| MinIO Console (Object Storage UI) | http://localhost:9001                                            |
| MinIO API Endpoint                | http://localhost:9000                                            |
| ClickHouse HTTP Interface         | http://localhost:8123                                            |
| ClickHouse Native TCP Client      | localhost:9004                                                   |
| PostgreSQL Connection             | `postgresql://admin:admin@localhost:5432/predictive_maintenance` |
| Kafka Bootstrap Broker            | `localhost:9092`                                                 |
| Spark Master URL (Cluster Submit) | `spark://localhost:7077`                                         |


---

# 🎯 Key Achievements

* ✅ End-to-End Data Engineering Platform
* ✅ Medallion Lakehouse Architecture
* ✅ Apache Iceberg Integration
* ✅ Incremental ETL Pipelines
* ✅ PostgreSQL + Kafka Data Ingestion
* ✅ Spark Structured Streaming
* ✅ Random Forest Real-Time Inference
* ✅ ClickHouse Analytics Layer
* ✅ Grafana Dashboards
* ✅ Apache Airflow Orchestration
* ✅ Metadata-Driven Processing
* ✅ Production-Oriented Project Structure

---

# 🚀 Future Improvements

Potential future enhancements include:

* MLflow experiment tracking
* Great Expectations for advanced data quality
* Incremental Gold aggregations
* Iceberg table compaction
* Partition evolution
* CI/CD with GitHub Actions
* Cloud deployment (AWS/Azure)
* Kubernetes deployment

---

# 👨‍💻 Author

**Mohammed Talal Shuja'a Al-Deen**

Computer Science Graduate | Data Engineer

This project was developed as a production-style Data Engineering capstone project demonstrating modern batch processing, streaming, machine learning, and analytics architectures.

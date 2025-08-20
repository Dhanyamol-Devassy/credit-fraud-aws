# Credit Card Fraud Detection on AWS with Airflow

This project implements a **hybrid data pipeline** for detecting fraudulent credit card transactions using both **batch processing** and **real-time streaming**. It combines AWS services with Apache Airflow orchestration to simulate a production-grade fraud detection system.

---

## Project Overview

This project demonstrates a **hybrid fraud detection system** with:

1. **Batch Pipeline (ETL + ML + Redshift):**
   - Airflow orchestrates ingestion of raw CSV data from Kaggle into **S3**.
   - **PySpark (via Spark)** cleans and preprocesses transactions.
   - Data is enriched with details like card id, location id, transaction id, city, transaction hour etc.
   - Transactions are **rule-tagged** and processed by **ML models**.
   - Results are loaded into **Redshift** (star schema: fact + dimension tables).
   - Queried via **QuickSight dashboards** for fraud trends.

2. **Streaming Pipeline (Kinesis + Lambda + DynamoDB + SNS):**
   - **Kinesis** ingests live transaction events.
   - **AWS Lambda** processes events in real-time.
   - Fraud is flagged using **rule-based + ML inference**.
   - Results are stored in **DynamoDB** for immediate querying.
   - Alerts are sent to **SNS topic** (e.g., email/SMS notifications).

---

## Setup Instructions

### 1. Clone Repository
```bash
git clone https://github.com/Dhanyamol-Devassy/credit-fraud-aws.git
cd credit-fraud-aws
```

### 2. Configure Environment
- Fill in AWS credentials, fernet keys, Redshift details, S3 bucket, and SNS/DynamoDB configuration in docker-compose.yaml.

### 3. Start Airflow (Docker)
```bash
cd docker/airflow
docker-compose up -d
usename=admin; password=admin
```
Airflow UI available at: [http://localhost:8080](http://localhost:8080)

### 4. AWS Setup
- **S3** bucket: Store raw + processed data.  
- **Spark**: Run ETL transformations.  
- **Redshift**: Store fact/dimension tables.  
- **DynamoDB**: Store real-time fraud alerts.  
- **SNS**: Send fraud notifications.  
- **Kinesis**: Simulate real-time transactions.  
- **Lambda**: Fraud detection function.

### 5. Run Batch Pipeline
- Trigger Airflow DAG: `fraud_batch_dag`
- Loads raw data → S3 → Spark ETL → Redshift → QuickSight

### 6. Run Streaming Pipeline
- Trigger Airflow DAG: `fraud_stream_dag`
- Kinesis → Lambda → DynamoDB → SNS alerts

---

## 📊 Dataset

- **Source**: [Kaggle Credit Card Fraud Detection Dataset](https://www.kaggle.com/mlg-ulb/creditcardfraud)
- ~284,807 transactions with 492 fraud cases (In the current repo, kept only 1k transactions)
- Highly imbalanced dataset (fraud ≈ 0.17%)

---

## Fraud Detection Methods

### Rule-Based:
Rule ID	Logic	Reason
R1	Amount > 2000	High-value transactions are riskier
R2	>3 transactions by same card_id in same hour	May indicate automation/card theft
R3	Amount is 0 or NULL	Potential test/system abuse
R4	Card number ends in 1111, 9999, etc. (simulated)	Synthetic card patterns
R5	City = Dubai (unusual for North American card)	Unusual geographic location
R6	Same card used in 2 cities within 1 hour (future)	Travel-impossible fraud
R7	Transaction between midnight and 4:00 AM	Suspicious off-hours


### ML-Based:
- **Random Forest**
- **Logistic Regression**
- **Isolation Forest** (unsupervised anomaly detection)

Models are trained offline and serialized as `.pkl` files, loaded by Lambda and batch jobs.

---

## Cost Estimation (AWS Cost Explorer)

Estimated **monthly cost** for a small-scale deployment:

| Service        | Usage Example                        | Est. Monthly Cost (USD) |
|----------------|--------------------------------------|--------------------------|
| S3             | 50 GB storage + 100K requests        | $2 – $5                 |
| Glue/Spark     | ETL jobs (10 DPUs × 1 hr/day)        | $150 – $200             |
| Redshift       | Serverless compute (100 RPU-hrs)     | $50 – $100              |
| Kinesis        | 1 shard, 1M PUTs/day                 | $20 – $30               |
| Lambda         | 1M requests + 500K GB-sec compute    | $5 – $10                |
| DynamoDB       | 1M writes + 1M reads/month           | $2 – $10                |
| SNS            | 100K notifications                   | <$1                     |
| **Total**      |                                      | **~$250 – $350**        |

> Costs will scale with dataset size, job frequency, and real-time traffic.

---

## Learning Outcomes

- Orchestrating **hybrid pipelines** with Airflow.  
- Designing **batch + real-time data flows**.  
- Integrating **AWS services (S3, Glue, Redshift, Kinesis, Lambda, DynamoDB, SNS)**.  
- Implementing **rule-based and ML-based anomaly detection**.  
- Building **end-to-end fraud detection dashboards**.  

---

## Future Improvements

- Deploy models via **SageMaker** for retraining.  
- Implement **CI/CD pipeline** for Airflow DAGs.  
- Add **Prometheus + Grafana** monitoring.  
- Optimize costs with **spot instances** for Glue/Spark.  

---

## Author

**Dhanyamol Devassy**  
AWS & Data Engineering Enthusiast  
GitHub: [Dhanyamol-Devassy](https://github.com/Dhanyamol-Devassy)

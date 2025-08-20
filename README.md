# Credit-Fraud Detection Pipeline

This project implements both **batch** (Spark+Airflow+Redshift) and **streaming** (Kinesis+Lambda+SNS+DynamoDB) pipelines.

## Prerequisites

- Docker & Docker-Compose
- AWS credentials with:
  - S3 read/write
  - Kinesis PutRecord
  - Lambda + SNS + DynamoDB
  - Redshift Data API access

## Getting Started

1. `docker-compose up --build`
2. `docker exec -it airflow-webserver bash`
   - `python /opt/airflow/scripts/train_fraud_model.py`
   - `airflow dags list`
   - Trigger `credit_fraud_batch_pipeline`
3. Monitor logs in `logs/`

## Suggestions

- **Secret management**: move AWS keys out of compose into Vault or IAM roles
- **Add unit tests** (pytest)
- **Parameterize** DAG inputs (dates, S3 prefixes)

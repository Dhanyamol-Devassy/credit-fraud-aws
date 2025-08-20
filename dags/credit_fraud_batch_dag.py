"""
Airflow DAG: Batch pipeline for credit-fraud detection.
"""
import os, sys
from datetime import timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.utils.dates import days_ago
# allow imports from scripts/
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "../scripts")))
from load_to_redshift import run_redshift_query
from config import S3_BRONZE_PREFIX  # e.g. S3_BRONZE_PREFIX="cc-fraud-dhanya-batch/bronze"

default_args = {
    "owner": "airflow",
    "start_date": days_ago(1),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

def ingest_raw_to_s3():
    """
    Upload the local CSV into S3 under bronze/creditcard.csv.
    """
    hook = S3Hook(aws_conn_id="aws_default")
    # split config var into bucket + key
    bucket, prefix = S3_BRONZE_PREFIX.split("/", 1)
    hook.load_file(
        filename="/opt/airflow/data/creditcard.csv",
        bucket_name=bucket,               # e.g. "cc-fraud-dhanya-batch"
        key=f"{prefix}/creditcard.csv",   # e.g. "bronze/creditcard.csv"
        replace=True
    )
with DAG(
    dag_id="credit_fraud_batch_pipeline",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    description="1) Ingest raw → S3, 2) enrich, 3) rule-tag, 4) ML predict, 5) load to Redshift",
) as dag:
    # 1) Ingest raw CSV into S3 (PythonOperator + S3Hook)
    ingest_raw = PythonOperator(
        task_id="bronze_ingest_raw_to_s3",
        python_callable=ingest_raw_to_s3,
        dag=dag,
    )
    # 2) Enrich & tag
    enrich = BashOperator(
        task_id="silver_enrich_data",
        bash_command="python /opt/airflow/scripts/enrich_and_tag.py",
    )
    # 3) Apply rule-based tagging
    apply_rules = BashOperator(
        task_id="gold_apply_rules",
        bash_command="python /opt/airflow/scripts/apply_rules.py",
    )
    # 4) Apply ML-based prediction
    ml_predict = BashOperator(
        task_id="gold_apply_ml_prediction",
        bash_command="python /opt/airflow/scripts/apply_ml_prediction_vectorized.py",
    )
    # 5) Load into Redshift
    load_rs = PythonOperator(
        task_id="load_to_redshift",
        python_callable=run_redshift_query,
    )
    ingest_raw >> enrich >> apply_rules >> ml_predict >> load_rs

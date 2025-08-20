# /opt/airflow/dags/fraud_streaming_dag.py
import os, sys
from datetime import timedelta
from airflow import DAG
from airflow.utils.dates import days_ago
from airflow.operators.python import PythonOperator

# allow imports from our scripts folder
sys.path.append(os.path.join(os.path.dirname(__file__), "../scripts"))

from stream_test_producer     import produce
from invoke_lambda_and_assert import invoke_and_assert
from check_dynamodb           import check_dynamo

default_args = {
    "owner": "airflow",
    "start_date": days_ago(1),
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="fraud_streaming_dag",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    description="Produce→InvokeLambda→Assert→CheckDynamo",
) as dag:

    produce_task = PythonOperator(
        task_id="produce_to_kinesis",
        python_callable=produce,
    )

    invoke_task = PythonOperator(
        task_id="invoke_lambda_and_assert",
        python_callable=invoke_and_assert,
    )

    check_task = PythonOperator(
        task_id="check_dynamodb",
        python_callable=check_dynamo,
        op_args=[
            "{{ ti.xcom_pull(task_ids='produce_to_kinesis') }}"
        ],
    )

    produce_task >> invoke_task >> check_task

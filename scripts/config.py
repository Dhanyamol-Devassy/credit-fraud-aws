"""
Global configuration and constants.
"""
import os

# AWS
AWS_REGION           = os.getenv("AWS_REGION", "us-east-1")
AWS_KINESIS_STREAM   = os.getenv("KINESIS_STREAM", "fraud-txn-stream")
AWS_SNS_TOPIC_ARN    = os.getenv("SNS_TOPIC_ARN")
AWS_DYNAMO_TABLE     = os.getenv("DYNAMO_TABLE", "fraud_stream_alerts")

# S3 buckets and paths
S3_BRONZE_PREFIX  = "cc-fraud-dhanya-batch/bronze"
S3_SILVER_PREFIX  = "cc-fraud-dhanya-batch/silver"
S3_GOLD_PREFIX    = "cc-fraud-dhanya-batch/gold"
#S3_LOG_BUCKET     = "cc-fraud-dhanya-batch/logs"
#LOG_S3_PREFIX     = "log"

# Local paths (in container)
MODEL_DIR            = "/opt/airflow/model"
SCRIPT_DIR           = "/opt/airflow/scripts"
QUERY_DIR            = "/opt/airflow/queries"
#LOG_DIR              = "/opt/airflow/logs"

# Redshift
REDSHIFT_WORKGROUP   = os.getenv("REDSHIFT_WORKGROUP", "fraud-workgroup")
REDSHIFT_DATABASE    = os.getenv("REDSHIFT_DATABASE", "dev")




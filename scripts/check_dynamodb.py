# /opt/airflow/scripts/check_dynamodb.py
import boto3

def check_dynamo(txn_id: str):
    """
    Fail if the exact transaction_id isn't in fraud_stream_alerts.
    """
    client = boto3.client("dynamodb", region_name="us-east-1")
    resp = client.get_item(
        TableName="fraud_stream_alerts",
        Key={"transaction_id": {"S": txn_id}},
        ConsistentRead=True
    )
    if "Item" not in resp:
        raise RuntimeError(f"transaction_id '{txn_id}' not found in DynamoDB")
    return True

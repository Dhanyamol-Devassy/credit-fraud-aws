import json
import boto3
import base64
import os
import logging
from model_predict import score

# --- Logging setup ---
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# --- AWS clients and environment variables ---
sns = boto3.client("sns")
dynamodb = boto3.resource("dynamodb")
TOPIC_ARN = os.environ.get("SNS_TOPIC_ARN")
DYNAMO_TABLE = os.environ.get("DYNAMO_TABLE", "fraud_stream_alerts")
table = dynamodb.Table(DYNAMO_TABLE)

def is_fraudulent(txn):
    """
    Applies rule-based logic and ML model (pure-Python) to a single transaction dict.
    Returns (rule_triggered, ml_flag, fraud_score).
    """
    # Build feature vector V1–V28 + Amount
    features = [txn.get(f"V{i}", 0.0) for i in range(1, 29)] + [txn.get("Amount", 0.0)]
    # ML inference
    fraud_score = score(features)
    ml_flag = fraud_score > 0.5

    # Rule-based detection
    rule_triggered = "R0:Clean"
    amt = txn.get("Amount", 0.0)
    if amt > 2000:
        rule_triggered = "R1:HighAmount"
    elif amt == 0:
        rule_triggered = "R3:ZeroAmount"
    elif str(txn.get("card_number", "")).count(str(txn.get("card_number", "") or "")[0]) >= 4:
        rule_triggered = "R4:RepeatedDigits"
    elif txn.get("region") == "International":
        rule_triggered = "R5:UnusualLocation"
    elif 0 <= txn.get("transaction_hour", 0) <= 4:
        rule_triggered = "R7:OffHours"

    return rule_triggered, ml_flag, fraud_score

def lambda_handler(event, context):
    """
    Kinesis-triggered Lambda handler. Decodes each record,
    applies fraud logic, and if flagged publishes to SNS and writes to DynamoDB.
    """
    for record in event.get("Records", []):
        # Decode the Kinesis data payload
        payload = json.loads(base64.b64decode(record["kinesis"]["data"]))
        logger.info(f"Received payload: {payload}")

        rule, ml_flag, fraud_score = is_fraudulent(payload)

        # Enrich payload
        payload.update({
            "rule_triggered":       rule,
            "ml_predicted_fraud":   ml_flag,
            "fraud_score":          fraud_score
        })

        # If any fraud detected, alert & persist
        if ml_flag or rule != "R0:Clean":
            logger.info("Fraud detected, sending SNS alert and writing to DynamoDB.")
            sns.publish(
                TopicArn=TOPIC_ARN,
                Message=json.dumps(payload),
                Subject="Fraud Alert"
            )
            table.put_item(Item={
                "transaction_id": payload.get("transaction_id", ""),
                **payload
            })
        else:
            logger.info("Transaction is clean.")

    return {
        "statusCode": 200,
        "body":       json.dumps("All records processed.")
    }

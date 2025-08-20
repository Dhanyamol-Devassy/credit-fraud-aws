# /opt/airflow/scripts/stream_test_producer.py
#!/usr/bin/env python3
import boto3, json, time, random
from config import AWS_KINESIS_STREAM, AWS_REGION

kinesis = boto3.client("kinesis", region_name=AWS_REGION)

def produce():
    """
    Put 20 mock records on Kinesis and return the last transaction_id.
    """
    last_txn = None
    for _ in range(20):
        rec = {
            "transaction_id": f"txn_{int(time.time()*1000)}",
            "card_id":        random.randint(100, 999),
            "Amount":         random.uniform(0.5, 5000),
            "location_id":    random.randint(0, 4),
            "transaction_hour": random.randint(0, 23),
            "region":         random.choice(["North America", "International"]),
            "card_number":    random.choice([4444555566667777, 5105105105105100]),
        }
        kinesis.put_record(
            StreamName=AWS_KINESIS_STREAM,
            Data=json.dumps(rec),
            PartitionKey=str(rec["card_id"]),
        )
        last_txn = rec["transaction_id"]
        time.sleep(1)
    return last_txn

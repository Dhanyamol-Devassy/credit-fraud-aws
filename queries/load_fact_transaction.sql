COPY fact_transactions (
    time_id,
    amount,
    card_id,
    location_id,
    transaction_hour,
    detected_rule,
    is_fraud
)
FROM 's3://cc-fraud-dhanya-batch/processed/csv_output/'
IAM_ROLE 'arn:aws:iam::914463533504:role/service-role/AmazonRedshift-CommandsAccessRole-20250804T015400'
FORMAT AS CSV
IGNOREHEADER 1
REGION 'us-east-1';

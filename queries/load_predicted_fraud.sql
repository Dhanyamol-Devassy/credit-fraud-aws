COPY public.predicted_fraud
FROM 's3://cc-fraud-dhanya-batch/processed/predicted_transactions/'
IAM_ROLE 'arn:aws:iam::914463533504:role/service-role/AmazonRedshift-CommandsAccessRole-20250804T015400'
FORMAT AS CSV
IGNOREHEADER 1
DELIMITER ',';

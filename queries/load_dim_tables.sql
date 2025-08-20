COPY dim_location
FROM 's3://cc-fraud-dhanya-batch/processed/dims/dim_location.csv'
IAM_ROLE 'arn:aws:iam::914463533504:role/service-role/AmazonRedshift-CommandsAccessRole-20250804T015400'
FORMAT AS CSV
IGNOREHEADER 1;

COPY dim_card
FROM 's3://cc-fraud-dhanya-batch/processed/dims/dim_card.csv'
IAM_ROLE 'arn:aws:iam::914463533504:role/service-role/AmazonRedshift-CommandsAccessRole-20250804T015400'
FORMAT AS CSV
IGNOREHEADER 1;

COPY dim_time
FROM 's3://cc-fraud-dhanya-batch/processed/dims/dim_time.csv'
IAM_ROLE 'arn:aws:iam::914463533504:role/service-role/AmazonRedshift-CommandsAccessRole-20250804T015400'
FORMAT AS CSV
IGNOREHEADER 1;

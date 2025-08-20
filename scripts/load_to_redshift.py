#!/usr/bin/env python3
"""
Reads SQL from queries/load_fact_transaction.sql and executes it via Redshift Data API.
"""
import boto3
import os
from config import REDSHIFT_WORKGROUP, REDSHIFT_DATABASE, AWS_REGION, QUERY_DIR

def run_redshift_query():
    print("Starting Redshift load")
    client = boto3.client('redshift-data', region_name=AWS_REGION)

    sql_path = os.path.join(QUERY_DIR, "load_fact_transaction.sql")
    with open(sql_path, "r") as f:
        sql = f.read()

    resp = client.execute_statement(
        WorkgroupName=REDSHIFT_WORKGROUP,
        Database=REDSHIFT_DATABASE,
        Sql=sql
    )
    print(f"Redshift execute-statement response: {resp}")
    return resp

if __name__ == "__main__":
    run_redshift_query()

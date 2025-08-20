#!/usr/bin/env python3
"""
Loads enriched Parquet, applies rule-based tagging, writes Parquet to processed/rule_tagged/
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, when
from pyspark.sql.window import Window
from config import S3_GOLD_PREFIX, S3_SILVER_PREFIX

def main():
    print("Starting rule-tagging job")
    spark = (
        SparkSession.builder
        .appName("FraudRuleTagging")
        .config("spark.hadoop.fs.s3a.impl",
                "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "com.amazonaws.auth.EnvironmentVariableCredentialsProvider")
        .config("spark.jars",
                "/opt/spark/jars/hadoop-aws.jar,"
                "/opt/spark/jars/aws-java-sdk-bundle.jar")
        .config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2")
        .config("spark.hadoop.fs.s3a.committer.name", "directory")
        .config("spark.hadoop.fs.s3a.committer.staging.conflict-mode", "replace")
        .getOrCreate()
    )


    input_path  = f"s3a://{S3_SILVER_PREFIX}/enriched_data/"
    output_path = f"s3a://{S3_GOLD_PREFIX}/rule_tagged/"

    df = spark.read.parquet(input_path)
    print(f"Loaded enriched data ({input_path})")

    # Frequency window
    windowSpec = Window.partitionBy("card_id", "time_id")
    df = df.withColumn("txn_count", count("*").over(windowSpec))

    # Tagging
    df = df.withColumn(
        "detected_rule",
        when(col("Amount") > 2000,        "R1:HighAmount")
       .when(col("Amount") == 0,          "R3:ZeroAmount")
       .when(col("card_number").cast("string").rlike(r"(.)\1{3,}"), "R4:RepeatedDigits")
       .when(col("region")=="International", "R5:UnusualLocation")
       .when(col("transaction_hour").between(0,4), "R7:OffHours")
       .when(col("txn_count") > 3,        "R2:HighFrequency")
       .otherwise("R0:Clean")
    )
    df = df.withColumn("is_fraud", col("detected_rule") != "R0:Clean")

    df.write.mode("overwrite").parquet(output_path)
    print(f"Rule-tagged data written to {output_path}")
    spark.stop()
    print("Rule-tagging job completed")

if __name__ == "__main__":
    main()

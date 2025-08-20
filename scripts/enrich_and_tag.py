#!/usr/bin/env python3
"""
Reads raw CSV from S3, enriches with IDs/timestamps/regions, writes Parquet to processed/enriched_data/
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_unixtime,
    lit,
    monotonically_increasing_id,
    when,
)
from config import S3_SILVER_PREFIX, S3_BRONZE_PREFIX
def main():
    print("Starting enrichment job")
    spark = (
        SparkSession.builder
        .appName("FraudEnrichment")
        .config("spark.hadoop.fs.s3a.impl","org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider","com.amazonaws.auth.EnvironmentVariableCredentialsProvider")
        .config("spark.jars","/opt/spark/jars/hadoop-aws.jar,""/opt/spark/jars/aws-java-sdk-bundle.jar")
        .config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2")
        .config("spark.hadoop.fs.s3a.committer.name", "directory")
        .config("spark.hadoop.fs.s3a.committer.staging.conflict-mode", "replace")
        .getOrCreate()
    )


    input_path  = f"s3a://{S3_BRONZE_PREFIX}/creditcard.csv"
    output_path = f"s3a://{S3_SILVER_PREFIX}/enriched_data/"

    df = spark.read.csv(input_path, header=True, inferSchema=True)
    print(f"Raw data loaded ({input_path})")

    # --- Enrichment steps ---
    df = (
        df
        .withColumn("card_id", (monotonically_increasing_id() % 1000).cast("int"))
        .withColumn("location_id", (monotonically_increasing_id() % 5).cast("int"))
        .withColumn("time_id", from_unixtime(col("Time")).cast("timestamp"))
        .withColumn("transaction_hour", ((col("Time") / 3600) % 24).cast("int"))
        .withColumn("city", when(col("location_id")==0, "Toronto")
                   .when(col("location_id")==1, "New York")
                   .when(col("location_id")==2, "London")
                   .when(col("location_id")==3, "Dubai")
                   .otherwise("Singapore"))
        .withColumn("region", when(col("city").isin("Toronto","New York"), "North America")
                   .otherwise("International"))
        .withColumn("card_number", col("card_id") + lit(4000000000000000))
        .withColumn("card_type", when((col("card_id") % 2)==0, "Visa")
                   .otherwise("MasterCard"))
        .withColumn("is_fraud", col("Class").cast("boolean"))
    )

    df.write.mode("overwrite").parquet(output_path)
    print(f"Enriched data written to {output_path}")
    spark.stop()
    print("Enrichment job completed")

if __name__ == "__main__":
    main()

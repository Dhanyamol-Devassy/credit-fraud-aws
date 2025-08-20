#!/usr/bin/env python3
"""
Loads rule-tagged Parquet, applies ML model via pandas_udf, writes CSV to processed/predicted_transactions/
"""
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql.functions import pandas_udf
from pyspark.sql.types import BooleanType, DoubleType
from config import S3_GOLD_PREFIX, MODEL_DIR
import pickle

def main():
    print("Starting ML prediction job")
    model_path  = f"{MODEL_DIR}/fraud_model.pkl"
    scaler_path = f"{MODEL_DIR}/scaler.pkl"

    with open(model_path, "rb")  as mf,          open(scaler_path, "rb") as sf:
        model  = pickle.load(mf)
        scaler = pickle.load(sf)
    print("Model and scaler loaded")

    spark = (
        SparkSession.builder
        .appName("MLPrediction")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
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


    input_path  = f"s3a://{S3_GOLD_PREFIX}/rule_tagged/"
    output_path = f"s3a://{S3_GOLD_PREFIX}/predicted_transactions/"

    df = spark.read.parquet(input_path)
    features = [f"V{i}" for i in range(1,29)] + ["Amount"]
    df = df.dropna(subset=features)
    print("Rule-tagged data loaded")

    @pandas_udf(BooleanType())
    def predict_label(*cols):
        pdf = pd.concat(cols, axis=1)
        pdf.columns = features
        return pd.Series(model.predict(scaler.transform(pdf)).astype(bool))

    @pandas_udf(DoubleType())
    def predict_score(*cols):
        pdf = pd.concat(cols, axis=1)
        pdf.columns = features
        return pd.Series(model.predict_proba(scaler.transform(pdf))[:,1])

    df = df.withColumn("predicted_label", predict_label(*[df[c] for c in features]))
    df = df.withColumn("predicted_score", predict_score(*[df[c] for c in features]))
    print("Predictions applied")

    df.select(
        "card_id", "location_id", "time_id", "transaction_hour",
        "detected_rule", "is_fraud", "predicted_label", "predicted_score"
    ).write.mode("overwrite").option("header", True).csv(output_path)
    print(f"Predicted transactions written to {output_path}")
    spark.stop()
    print("ML prediction job completed")

if __name__ == "__main__":
    main()

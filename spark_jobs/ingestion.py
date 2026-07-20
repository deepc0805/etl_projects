from pyspark.sql import SparkSession
import yaml
from datetime import datetime
import boto3
import logging
from botocore.exceptions import ClientError

def create_spark_session():
    spark = (
        SparkSession.builder
        .appName("sales ETL pipeline")
        .getOrCreate()
    )
    return spark

def read_config(file_path):
    with open(file_path, "r") as file:
        config = yaml.safe_load(file)

    return config


def get_today_filename(app_config):
    today = datetime.now().strftime(app_config["date_format"])
    filename = f"sales_data_{today}.csv"

    return filename

def file_exists(bucket_name, object_key):
    s3_client = boto3.client("s3")
    try:
        s3_client.head_object(
            Bucket = bucket_name,
            Key = object_key
        )
        logging.info(f"File found:{object_key}")
        return True
    except ClientError:
        logging.error(f"File not found:{object_key}")
        return False

def read_csv_from_s3(spark, bucket_name, object_key):
    s3_path = f"s3a://{bucket_name}/{object_key}"
    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(s3_path)
    )

    logging.info(f"File successfully loaded from S3: {s3_path}")
    return df
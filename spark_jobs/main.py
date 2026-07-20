import os

from spark_jobs.validator import split_valid_invalid
print("Current Working Directory:", os.getcwd())

from pyspark.sql import SparkSession
import yaml
from datetime import datetime
import boto3
import logging
from botocore.exceptions import ClientError


from spark_jobs.ingestion import create_spark_session, read_csv_from_s3, read_config, get_today_filename, file_exists, read_csv_from_s3
from spark_jobs.validator import validate_schema, validate_nulls, validate_amount, validate_status, validate_order_date, split_valid_invalid
from spark_jobs.logger import setup_logger


def main():

    setup_logger()

    logging.info("Pipeline execution started.")

    spark = create_spark_session()

    aws_config = read_config("config/aws_config.yml")
    app_config = read_config("config/app_config.yml")

    filename = get_today_filename(app_config)
    object_key = f"input/{filename}"


    exists = file_exists (
        aws_config["bucket_name"],
        object_key
    )

    if not exists:
        logging.error(f"Pipeline stopped. File '{object_key}' not found.")
        spark.stop()
        return
    
    logging.info(f"File found: {object_key}")

    spark.stop()
    logging.info("Pipeline execution completed successfully.")

    raw_orders_df = read_csv_from_s3(
        spark,
        aws_config["bucket_name"],
        object_key
    )

    schema_valid = validate_schema(
        raw_orders_df, app_config["expected_schema"]
    )

    if not schema_valid:
        logging.error("Schema validation failed. Pipeline stopped.")
        spark.stop()
        return

    df = validate_nulls(raw_orders_df, app_config["critical_columns"])
    df = validate_amount(raw_orders_df, app_config["minimum_order_amount"], app_config["error_messages"]["invalid_amount"])
    df = validate_status(raw_orders_df, app_config["valid_status_values"], app_config["error_messages"]["invalid_status"])
    df = validate_order_date(raw_orders_df)

    valid_df, invalid_df = split_valid_invalid(raw_orders_df)

if __name__ == "__main__":
    main()

    

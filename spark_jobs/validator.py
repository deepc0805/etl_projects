import logging
from pyspark.sql.functions import col, concat_ws, lit, current_date, when



def validate_schema(df, expected_columns):
    actual_columns = df.columns
    missing_columns = [
        column
        for column in expected_columns
        if column not in actual_columns
    ]
    if missing_columns:
        logging.error(f"Missing columns: {missing_columns}")
        return False
    logging.info("Schema validation passed.")
    return True


def validate_nulls(df, critical_columns):
    condition = None
    for column in critical_columns:
        if condition is None:
            condition = col(column).isNull()
        else:
            condition = condition | col(column).isNull()
    invalid_df = (
        df.filter(condition)
        .withColumn(
            "error_reason",
            lit("Null value found in critical column")
        )
    )

    valid_df = df.filter(~condition)

    logging.info(
        f"Valid Records: {valid_df.count()}"
    )
    logging.info(
        f"Invalid Records: {invalid_df.count()}"
    )

    return valid_df, invalid_df

def validate_amount(df, minimum_order_amount):

    logging.info("Starting amount validation.")
    error_message = f"Amount must be greater than {minimum_order_amount}"

    df = df.withColumn(
    "validation_error",
    when(
        col("amount")<=minimum_order_amount,
        concat_ws(
            ";",
            col("validation_error"),
            lit(error_message)
        )
    ).otherwise(col("validation_error"))
    )

    logging.info("Amount validation completed.")
    return df


def validate_status(df, valid_status_values):
    logging.info("Starting status validation.")
    error_message = f"Invalid Order Status"

    df = df.withColumn(
        "validation_error",
        when(
            ~col("status").isin(valid_status_values),
            concat_ws(
                ";",
                col("validation_error"),
                lit(error_message)
            )
        ).otherwise(col("validation_error"))
    )
    logging.info("Status validation completed.")
    return df

def validate_order_date(df):
    logging.info("Starting order date validation.")
    error_message = "Order date cannot be in the future"

    df = df.withColumn (
        "validation_error",
        when(
            col("order_date") > current_date(),
            concat_ws(
                ";",
                col("validation_error"),
                lit(error_message)
            )
        ).otherwise(col("validation_error"))
    )
    logging.info("Order date validation completed.")
    return df

def split_valid_invalid(df):
    logging.info("Splitting valid and invalid records.")

    valid_df = df.filter(
        col("validation_error").isNull()
        )
    
    invalid_df = df.filter(
        col("validation_error").isNotNull()
        )

    logging.info(f"Successfully split records.")

    return valid_df, invalid_df
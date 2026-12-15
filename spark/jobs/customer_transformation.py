import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def transform_customers(input_path: str, output_path: str):
    spark = (
        SparkSession.builder
        .appName("customer_etl")
        .getOrCreate()
    )

    print(f"Reading source dataset: {input_path}")

    customers_df = (
        spark.read
        .option("header", True)
        .option("inferSchema", True)
        .csv(input_path)
    )

    print("Source schema")
    customers_df.printSchema()

    print(f"Source record count: {customers_df.count()}")

    transformed_df = (
        customers_df

        # Remove records without required fields
        .filter(
            F.col("customer_id").isNotNull()
            & F.col("first_name").isNotNull()
            & F.col("last_name").isNotNull()
            & F.col("email").isNotNull()
        )

        # Remove duplicate customer IDs
        .dropDuplicates(["customer_id"])

        # Normalize names and email
        .withColumn("first_name", F.trim(F.col("first_name")))
        .withColumn("last_name", F.trim(F.col("last_name")))
        .withColumn("email", F.lower(F.trim(F.col("email"))))
        .withColumn("country", F.trim(F.col("country")))

        # Create full name
        .withColumn(
            "full_name",
            F.concat_ws(" ", F.col("first_name"), F.col("last_name"))
        )

        # Categorize customers by age
        .withColumn(
            "age_group",
            F.when(F.col("age") < 30, "Young Adult")
            .when(F.col("age") < 45, "Adult")
            .otherwise("Senior")
        )

        # Add processing timestamp
        .withColumn(
            "processed_at",
            F.current_timestamp()
        )
    )

    print(f"Transformed record count: {transformed_df.count()}")

    (
        transformed_df.write
        .mode("overwrite")
        .parquet(output_path)
    )

    print(f"Transformed dataset saved to: {output_path}")

    transformed_df.show(truncate=False)

    spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()

    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True)

    args = parser.parse_args()

    transform_customers(
        input_path=args.input,
        output_path=args.output
    )
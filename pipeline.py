import os
import glob
import json
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DoubleType
from pyspark.sql.functions import col, sha2, current_timestamp, avg, count

def get_spark_session():
    """Initializes and returns a local PySpark session."""
    spark = SparkSession.builder \
        .appName("WorkforceDataPipeline") \
        .master("local[*]") \
        .config("spark.driver.host", "127.0.0.1") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark

def transform_silver(df):
    """
    Silver Layer Transformation:
    - Filters out invalid employee records
    - Hashes PII (email) using SHA-256
    - Adds processed_at timestamp
    """
    return df \
        .filter(col("employee_id").isNotNull()) \
        .withColumn("email_hashed", sha2(col("email"), 256)) \
        .drop("email") \
        .withColumn("processed_at", current_timestamp().cast("string"))

def transform_gold(df):
    """
    Gold Layer Transformation:
    - Aggregates metrics by department
    - Calculates total employees and average salary
    """
    return df.groupBy("department") \
        .agg(
            count("employee_id").alias("total_employees"),
            avg("salary").alias("average_salary")
        )

def run_pipeline():
    print("\n🚀 Initializing PySpark Session...")
    spark = get_spark_session()

    landing_dir = os.path.abspath("./landing_data")
    json_files = glob.glob(os.path.join(landing_dir, "*.json"))

    if not json_files:
        print(f"\n⚠️  No JSON files found in {landing_dir}!")
        spark.stop()
        return

    print(f"\n=== [BRONZE LAYER] Found {len(json_files)} Raw File(s) in Landing Zone ===")

    schema = StructType([
        StructField("employee_id", IntegerType(), True),
        StructField("name", StringType(), True),
        StructField("email", StringType(), True),
        StructField("department", StringType(), True),
        StructField("salary", DoubleType(), True)
    ])

    bronze_df = spark.read.option("multiLine", "true").schema(schema).json(json_files)
    
    print(f"Total Raw Records Read: {bronze_df.count()}")
    bronze_df.show(truncate=False)

    # -------------------------------------------------------------
    # SILVER LAYER
    # -------------------------------------------------------------
    print("\n=== [SILVER LAYER] Applying Transformations & PII Hashing ===")
    silver_df = transform_silver(bronze_df)
    silver_df.show(truncate=False)

    output_dir = os.path.abspath("./output")
    os.makedirs(output_dir, exist_ok=True)

    silver_records = [row.asDict() for row in silver_df.collect()]
    silver_json_path = os.path.join(output_dir, "silver_employees.json")
    with open(silver_json_path, "w") as f:
        json.dump(silver_records, f, indent=4)
    print(f"✅ Silver dataset written to: {silver_json_path}")

    # -------------------------------------------------------------
    # GOLD LAYER
    # -------------------------------------------------------------
    print("\n=== [GOLD LAYER] Department Summary Metrics ===")
    gold_df = transform_gold(silver_df)
    gold_df.show(truncate=False)

    gold_records = [row.asDict() for row in gold_df.collect()]
    gold_json_path = os.path.join(output_dir, "gold_department_metrics.json")
    with open(gold_json_path, "w") as f:
        json.dump(gold_records, f, indent=4)
    print(f"✅ Gold dataset written to: {gold_json_path}")

    print("\n🎉 Pipeline Execution Completed Successfully!")
    spark.stop()

if __name__ == "__main__":
    run_pipeline()
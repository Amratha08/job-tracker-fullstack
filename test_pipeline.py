import os
import sys

# Explicitly set PySpark to use the virtual environment's Python executable
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

import pytest
import hashlib
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DoubleType
from pipeline import transform_silver, transform_gold

@pytest.fixture(scope="session")
def spark():
    """Provides an isolated PySpark session for unit testing."""
    session = SparkSession.builder \
        .appName("PyTestWorkforcePipeline") \
        .master("local[1]") \
        .config("spark.driver.host", "127.0.0.1") \
        .config("spark.sql.shuffle.partitions", "1") \
        .config("spark.ui.enabled", "false") \
        .getOrCreate()
    
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()

def test_transform_silver_pii_hashing(spark):
    """Verify email is removed and replaced with valid SHA-256 hash."""
    schema = StructType([
        StructField("employee_id", IntegerType(), True),
        StructField("name", StringType(), True),
        StructField("email", StringType(), True),
        StructField("department", StringType(), True),
        StructField("salary", DoubleType(), True)
    ])

    test_data = [(1001, "Melvita Louis", "melvita@example.com", "Engineering", 85000.0)]
    input_df = spark.createDataFrame(test_data, schema)

    silver_df = transform_silver(input_df)
    result = silver_df.collect()[0]

    # Assertions
    assert "email" not in silver_df.columns
    assert "email_hashed" in silver_df.columns

    expected_hash = hashlib.sha256("melvita@example.com".encode("utf-8")).hexdigest()
    assert result["email_hashed"] == expected_hash

def test_transform_gold_aggregations(spark):
    """Verify department grouping and average salary calculation."""
    schema = StructType([
        StructField("employee_id", IntegerType(), True),
        StructField("department", StringType(), True),
        StructField("salary", DoubleType(), True)
    ])

    test_data = [
        (1001, "Engineering", 80000.0),
        (1002, "Engineering", 100000.0),
        (1003, "Finance", 90000.0)
    ]
    input_df = spark.createDataFrame(test_data, schema)

    gold_df = transform_gold(input_df)
    results = {row["department"]: row.asDict() for row in gold_df.collect()}

    # Assertions
    assert results["Engineering"]["total_employees"] == 2
    assert results["Engineering"]["average_salary"] == 90000.0
    assert results["Finance"]["total_employees"] == 1
    assert results["Finance"]["average_salary"] == 90000.0
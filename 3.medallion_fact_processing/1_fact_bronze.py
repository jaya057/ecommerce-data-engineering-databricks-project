# Databricks notebook source
# MAGIC %md
# MAGIC ### Ingest Fact Data into Bronze Layer

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DateType, BooleanType
import pyspark.sql.functions as F
from datetime import datetime
import os

# COMMAND ----------

catalog_name = 'ecommerce_project_1'

# COMMAND ----------

# MAGIC %md
# MAGIC #### Setting up current date variable to Archive in Date folder

# COMMAND ----------

archive_date = datetime.now().strftime("%Y-%m-%d")
print("archive_date : ",archive_date)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Order Items

# COMMAND ----------

order_items_schema = StructType([
    StructField("dt",                 StringType(), True),
    StructField("order_ts",           StringType(), True),
    StructField("customer_id",        StringType(), True),
    StructField("order_id",           StringType(), True),
    StructField("item_seq",           StringType(), True),
    StructField("product_id",         StringType(), True),
    StructField("quantity",           StringType(), True),
    StructField("unit_price_currency",StringType(), True),
    StructField("unit_price",         StringType(), True),
    StructField("discount_pct",       StringType(), True),
    StructField("tax_amount",         StringType(), True),
    StructField("channel",            StringType(), True),
    StructField("coupon_code",        StringType(), True),
])

# COMMAND ----------

# Load data using the schema defined
raw_data_path = "/Volumes/ecommerce_project_1/pre_raw/rawdata/order_items/landing/*.csv"

df = spark.read.option("header", "true").option("delimiter", ",").schema(order_items_schema).csv(raw_data_path) \
    .withColumn("_source_file", F.col("_metadata.file_path")) \
    .withColumn("ingest_timestamp", F.current_timestamp())

# COMMAND ----------

display(df.limit(5))

# COMMAND ----------

archive_base_path = f"/Volumes/ecommerce_project_1/pre_raw/backup/{archive_date}/order_items/"
print("archive_base_path : ",archive_base_path)

try:
    # Write to Bronze Delta Table
    (
        # --> .mode("overwrite") : Deletes/replaces existing data and writes only the new data.For, 
        # --> .mode("append")    : Adds new records to the existing table/files. Existing data remains.
        df.write
              .format("delta")
              .mode("overwrite")
              .option("mergeSchema", "true")
              .saveAsTable(f"{catalog_name}.bronze.brz_order_items")
    )

    # Create archive folder
    dbutils.fs.mkdirs(archive_base_path)

    # Get all processed source files
    source_files = (
        df.select("_source_file")
          .distinct()
          .collect()
    )

    # Archive each file
    for row in source_files:
        source_file = row["_source_file"]
        file_name = os.path.basename(source_file)
        destination_file = f"{archive_base_path}{file_name}"
        dbutils.fs.mv(source_file, destination_file)

    print("Delta load and file archival completed successfully.")

except Exception as e:
    print(f"Pipeline failed: {str(e)}")
    raise

# COMMAND ----------

from datetime import datetime
import os

archive_date = datetime.now().strftime("%Y-%m-%d")

archive_base_path = f"/Volumes/ecommerce_project_1/pre_raw/backup/{archive_date}/order_items/"

print(archive_base_path)

dbutils.fs.mkdirs(archive_base_path)
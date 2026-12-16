# Databricks notebook source
# MAGIC %md
# MAGIC ingestion raw dim data into bronze

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DateType, TimestampType, FloatType
import pyspark.sql.functions as F
from datetime import datetime
import os 

# COMMAND ----------

catalog_name = 'ecommerce_project_1'

# COMMAND ----------

# MAGIC %md
# MAGIC creating archive folder for backup 
# MAGIC

# COMMAND ----------

archive_date = datetime.now().strftime("%Y-%m-%d")
print("Archive date: ",archive_date)


# COMMAND ----------

# S3 source
source = "s3://jaya-first-bucket/ecomm_rawdata/incremental_load/order_items/"

# Databricks Volume destination
destination = "/Volumes/ecommerce_project_1/pre_raw/rawdata/order_items/landing/"

# Create destination directory
dbutils.fs.mkdirs(destination)

# Copy files from S3 to Databricks Volume
print(f"FROM: {source}")
print(f"TO: {destination}")

dbutils.fs.cp(source, destination, recurse=True)

print("Incremental data copied successfully.")
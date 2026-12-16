# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE CATALOG IF NOT EXISTS ecommerce_project_1;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC USE catalog ecommerce_project_1

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS ecommerce_project_1.bronze;
# MAGIC CREATE SCHEMA IF NOT EXISTS ecommerce_project_1.silver;
# MAGIC CREATE SCHEMA IF NOT EXISTS ecommerce_project_1.gold;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW DATABASES FROM ecommerce_project_1;

# COMMAND ----------

# %sql
# DROP catalog IF EXISTS ecommerce_project_1 CASCADE;
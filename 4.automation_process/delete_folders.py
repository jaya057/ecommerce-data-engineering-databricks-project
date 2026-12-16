# Databricks notebook source
# MAGIC %sql
# MAGIC
# MAGIC /* DELETING ALL THE TABLES */
# MAGIC
# MAGIC -- BRONGE LAYER
# MAGIC DROP TABLE IF EXISTS ecommerce_project_1.bronze.brz_brands;
# MAGIC DROP TABLE IF EXISTS ecommerce_project_1.bronze.brz_calendar;
# MAGIC DROP TABLE IF EXISTS ecommerce_project_1.bronze.brz_category;
# MAGIC DROP TABLE IF EXISTS ecommerce_project_1.bronze.brz_customers;
# MAGIC DROP TABLE IF EXISTS ecommerce_project_1.bronze.brz_order_items;
# MAGIC DROP TABLE IF EXISTS ecommerce_project_1.bronze.brz_products;
# MAGIC
# MAGIC -- SILVER LAYER
# MAGIC DROP TABLE IF EXISTS ecommerce_project_1.silver.slv_brands;
# MAGIC DROP TABLE IF EXISTS ecommerce_project_1.silver.slv_calendar;
# MAGIC DROP TABLE IF EXISTS ecommerce_project_1.silver.slv_category;
# MAGIC DROP TABLE IF EXISTS ecommerce_project_1.silver.slv_customers;
# MAGIC DROP TABLE IF EXISTS ecommerce_project_1.silver.slv_order_items;
# MAGIC DROP TABLE IF EXISTS ecommerce_project_1.silver.slv_products;
# MAGIC
# MAGIC -- GOLD LAYER
# MAGIC DROP TABLE IF EXISTS ecommerce_project_1.gold.gld_dim_customers;
# MAGIC DROP TABLE IF EXISTS ecommerce_project_1.gold.gld_dim_date;
# MAGIC DROP TABLE IF EXISTS ecommerce_project_1.gold.gld_dim_products;
# MAGIC DROP TABLE IF EXISTS ecommerce_project_1.gold.gld_fact_order_items;
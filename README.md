# End-to-End E-Commerce Data Engineering Project

## Project Overview

This project implements an end-to-end E-Commerce Data Engineering solution using AWS S3, Databricks, PySpark, SQL, and Delta Lake.

The project follows the Medallion Architecture (Bronze, Silver, and Gold) to transform raw e-commerce data into analytics-ready datasets. It includes full-load and incremental-load pipelines, workflow orchestration, dimensional data modeling, and interactive sales dashboards.

## Technologies Used

- AWS S3
- Azure-independent Databricks Lakehouse
- Apache Spark
- PySpark
- Python
- SQL
- Delta Lake
- Unity Catalog
- Databricks Jobs and Pipelines
- Databricks SQL Dashboards
- Git and GitHub

## Project Architecture

```mermaid
flowchart TD
    A[AWS S3 - Source CSV Files] --> B[Databricks Pre-Raw Volume]
    B --> C[Bronze Layer - Raw Delta Tables]
    C --> D[Silver Layer - Cleaned Data]
    D --> E[Gold Layer - Fact and Dimension Tables]
    E --> F[SQL Analytics]
    F --> G[Interactive Sales Dashboards]
    C --> H[Backup and File Archival]
    I[Databricks Jobs and Pipelines] -.-> B
    I -.-> C
    I -.-> D
    I -.-> E
```

## Source Datasets

The project processes six categories of e-commerce data:

- Brands
- Categories
- Customers
- Calendar
- Products
- Order Items

## Medallion Architecture

### 1. Pre-Raw Layer

- Connect AWS S3 with Databricks.
- Ingest CSV files into Unity Catalog Volumes.
- Organize files into dataset-specific folders.
- Maintain raw data and backup volumes.

### 2. Bronze Layer

- Read CSV files using PySpark.
- Apply predefined schemas.
- Convert raw files into Delta tables.
- Add source file and ingestion timestamp metadata.
- Archive processed source files.

Bronze Tables:

- brz_brands
- brz_category
- brz_customers
- brz_calendar
- brz_products
- brz_order_items

### 3. Silver Layer

- Perform data cleaning and transformation.
- Remove duplicate records.
- Standardize data for downstream processing.
- Store refined datasets as Delta tables.

Silver Tables:

- slv_brands
- slv_category
- slv_customers
- slv_calendar
- slv_products
- slv_order_items

### 4. Gold Layer

- Implement dimensional data modeling.
- Create fact and dimension tables.
- Prepare business-ready datasets.
- Support analytical queries and reporting.

Gold Tables:

- gld_dim_customers
- gld_dim_products
- gld_dim_date
- gld_fact_order_items

## Data Pipelines

### Full Load Pipeline

Processes the initial historical datasets from AWS S3 through the Medallion Architecture.

```mermaid
flowchart LR
    A[S3 Connection] --> B[Pre-Raw]
    B --> C[Bronze]
    C --> D[Silver]
    D --> E[Gold]
```

### Incremental Load Pipeline

Designed to process newly arriving transactional files without reprocessing the entire historical dataset.

```mermaid
flowchart LR
    A[S3 Connection] --> B[Incremental Fact Bronze]
    B --> C[Incremental Fact Silver]
    C --> D[Incremental Fact Gold]
```

## Workflow Orchestration

Databricks Jobs and Pipelines are used to manage:

- Notebook execution
- Task dependencies
- Full-load processing
- Incremental-load processing
- Pipeline monitoring
- Error handling
- File archival

## Repository Structure

```text
ecommerce-data-engineering-databricks-project/
|
|-- 1_setup/
|-- 2.medallion_dim_processing/
|-- 3.medallion_fact_processing/
|-- 4.automation_process/
|-- 5.incremental_load/
|-- 6.s3_connection/
|-- README.md
```

## Business Analytics and Dashboards

Databricks SQL Dashboards provide insights into:

- Monthly gross sales
- Monthly net sales
- Total discounts
- Total orders
- Units sold
- Monthly sales trends
- Mobile and website sales performance

## Key Project Features

- End-to-end cloud data ingestion
- Medallion Architecture implementation
- PySpark data transformations
- Delta Lake storage
- Full and incremental load workflows
- Data deduplication
- Fact and dimension modeling
- Source file tracking
- Processed file archival
- Workflow orchestration
- Interactive business dashboards

## How to Run the Project

1. Configure AWS S3 access in Databricks.
2. Import the project notebooks into Databricks Workspace.
3. Execute the setup notebooks.
4. Create the required catalog, schemas, and volumes.
5. Upload source CSV files to AWS S3.
6. Execute the full-load pipeline.
7. Validate Bronze, Silver, and Gold tables.
8. Upload new transactional files.
9. Execute the incremental-load pipeline.
10. Validate the updated tables and refresh dashboards.

## Learning Outcomes

- Cloud-based data engineering
- ETL pipeline development
- Distributed data processing using PySpark
- Lakehouse and Medallion Architecture
- Dimensional data modeling
- Full and incremental data ingestion
- Workflow orchestration
- SQL-based business intelligence

## Future Enhancements

- Automated data quality validation
- Pipeline failure notifications
- CI/CD integration
- Enhanced incremental processing
- Advanced business analytics

## Author

**Aemula Jayamma**

Aspiring Data Engineer

GitHub: https://github.com/jaya057

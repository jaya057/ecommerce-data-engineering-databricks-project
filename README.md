## Project Overview

This project implements an end-to-end E-Commerce Data Engineering solution using AWS S3, Databricks, PySpark, SQL, and Delta Lake.

The project follows the Medallion Architecture (Bronze, Silver, and Gold) to transform raw e-commerce data into analytics-ready datasets. It includes full-load and incremental-load pipelines, workflow orchestration, dimensional data modeling, and interactive sales dashboards.


## 🛠️ Technologies Used

![AWS S3](https://img.shields.io/badge/AWS_S3-FF9900?style=for-the-badge&logo=amazons3&logoColor=white)
![Databricks](https://img.shields.io/badge/Databricks-FF3621?style=for-the-badge&logo=databricks&logoColor=white)
![Python](https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![SQL](https://img.shields.io/badge/SQL-00758F?style=for-the-badge)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-008BCB?style=for-the-badge)
![Unity Catalog](https://img.shields.io/badge/Unity_Catalog-6941C6?style=for-the-badge)
![Git](https://img.shields.io/badge/Git-F05032?style=for-the-badge&logo=git&logoColor=white)
![GitHub](https://img.shields.io/badge/GitHub-24292E?style=for-the-badge&logo=github&logoColor=white)

## 🏗️ Project Architecture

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

    style A fill:#FF9900,stroke:#CC7700,color:#172232
    style B fill:#2563EB,stroke:#1D4ED8,color:#FFFFFF
    style C fill:#B87333,stroke:#8B4513,color:#FFFFFF
    style D fill:#CBD5E1,stroke:#64748B,color:#000000
    style E fill:#FFD700,stroke:#DAA520,color:#000000
    style F fill:#7C3AED,stroke:#5B21B6,color:#FFFFFF
    style G fill:#059669,stroke:#047857,color:#FFFFFF
    style H fill:#475569,stroke:#334155,color:#FFFFFF
    style I fill:#FF3621,stroke:#CC2919,color:#FFFFFF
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

```mermaid
flowchart LR
    A[(Bronze - Raw Data)] --> B[(Silver - Cleaned Data)]
    B --> C[(Gold - Business Data)]

    style A fill:#B87333,stroke:#8B4513,color:#FFFFFF
    style B fill:#CBD5E1,stroke:#64748B,color:#000000
    style C fill:#FFD700,stroke:#DAA520,color:#000000
```


## Data Pipelines

### Full Load Pipeline

Processes the initial historical datasets from AWS S3 through the Medallion Architecture.

```mermaid
flowchart TD
    A[AWS S3 - Full Load CSV Files]
    B[s3_connection - Raw Data Ingestion]
    C[ecom_dim_fact - Ecomm_Pipeline]
    D[Gold Layer - Fact and Dimension Tables]

    A --> B
    B --> C
    C --> D

    style A fill:#FF9900,stroke:#CC7700,color:#000000
    style B fill:#2563EB,stroke:#1D4ED8,color:#FFFFFF
    style C fill:#FF3621,stroke:#CC2919,color:#FFFFFF
    style D fill:#FFD700,stroke:#DAA520,color:#000000
```

### Incremental Load Pipeline

Designed to process newly arriving transactional files without reprocessing the entire historical dataset.

```mermaid
flowchart LR
    A[AWS S3 - New Files] --> B[Incremental Bronze]
    B --> C[Incremental Silver]
    C --> D[Incremental Gold]

    style A fill:#FF9900,color:#000000
    style B fill:#B87333,color:#FFFFFF
    style C fill:#CBD5E1,color:#000000
    style D fill:#FFD700,color:#000000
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

## Project Screenshots

### Full Load Pipeline

![Full Load Pipeline](screenshots/full_load_pipeline.png)

### Incremental Load Pipeline

![Incremental Pipeline](screenshots/incremental_pipeline.png)

### Monthly Sales Dashboard

![Monthly Sales Report](screenshots/Monthly_sales_report.png)

### Monthly Sales by Channel

![Channel Sales](screenshots/Monthly_sales_report%282%29.png)

## Author

**Aemula Jayamma**

Aspiring Data Engineer

GitHub: https://github.com/jaya057

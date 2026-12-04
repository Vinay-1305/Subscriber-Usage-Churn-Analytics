# Subscriber Usage & Churn Analytics
### End-to-End Data Engineering Project | Databricks | PySpark

## Project Overview

This project demonstrates an end-to-end data engineering pipeline designed to analyze subscriber usage, customer churn, revenue, and support ticket patterns in the telecommunications industry.

The solution uses **Databricks and PySpark** to ingest raw CSV datasets, perform data cleansing and validation, transform data into analytics-ready tables, and present business insights through a Databricks AI/BI Dashboard.

The pipeline follows the **Medallion Architecture (Bronze, Silver, and Gold)** to improve data quality and organize data processing into structured layers.

## Business Problem

Telecommunication companies need to understand why subscribers leave, how customers use their services, and whether network quality or customer support experiences are associated with churn.

This project addresses key business questions:

- Which regions and subscription plans experience higher churn?
- What are the major reasons subscribers leave?
- How do usage and revenue vary across regions and plans?
- Which regions experience more dropped calls?
- How many customer support tickets are raised?
- Are higher support ticket volumes associated with higher churn?
- How does network quality relate to subscriber retention?

## Technology Stack

| Technology | Purpose |
|---|---|
| Databricks | Data engineering and analytics platform |
| Python | Pipeline development |
| PySpark | Distributed data processing |
| Delta Lake | Data storage |
| Auto Loader | Incremental CSV ingestion |
| Lakeflow Spark Declarative Pipelines | Pipeline development and execution |
| Medallion Architecture | Layered data processing |
| Databricks AI/BI Dashboard | Data visualization and reporting |
| Databricks Workflows | Workflow orchestration |

## Dataset

The project uses four synthetic CSV datasets covering January–June 2026.

| Dataset | Description |
|---|---|
| plans.csv | Subscription plan information |
| subscribers.csv | Subscriber details and churn information |
| usage.csv | Monthly data, voice, SMS, and billing information |
| tickets.csv | Customer support ticket information |

## Data Pipeline Architecture

The pipeline follows the Medallion Architecture.

### 1. Bronze Layer – Raw Data Ingestion

- Ingested four CSV datasets using Databricks Auto Loader.
- Preserved source records before applying transformations.
- Added ingestion metadata, including timestamps and source filenames.
- Stored ingested data as Delta streaming tables.

**Bronze Tables:**
- bronze_plans
- bronze_subscribers
- bronze_usage
- bronze_tickets

### 2. Silver Layer – Data Cleaning & Validation

The Silver layer prepares reliable data for downstream analytics.

Key operations include:

- Data type conversion and standardization.
- Handling missing and invalid values.
- Duplicate record detection.
- Date and numeric field validation.
- Data quality checks.
- Separation of valid and rejected records.

Both validated staging datasets and valid/rejected datasets are created for the source entities.

### 3. Gold Layer – Business Analytics

The Gold layer contains analytics-ready datasets designed to answer business questions.

| Gold Table | Purpose |
|---|---|
| gold_churn_summary | Subscriber churn analysis by region and plan |
| gold_usage_summary | Usage and revenue analysis |
| gold_ticket_summary | Customer support ticket analysis |
| gold_churn_drivers | Analysis of churn patterns by ticket volume and network quality |

## Dashboard

A Databricks AI/BI Dashboard was developed using the Gold datasets.

The dashboard focuses on three analytical areas:

**1. Churn Overview**
- Total subscribers
- Churned subscribers
- Churn rate
- Churn by region and subscription plan
- Churn reasons

**2. Usage & Revenue**
- Monthly revenue trends
- Data usage by plan type
- Dropped calls by region
- Average Revenue Per User (ARPU)

**3. Support & Churn Drivers**
- Total support tickets
- Average ticket resolution time
- Escalated tickets
- Churn patterns by ticket volume
- Churn patterns by network quality

## Key Learning Outcomes

Through this project, I gained practical experience in:

- Building layered data pipelines using the Medallion Architecture.
- Ingesting data with Databricks Auto Loader.
- Developing transformations using PySpark.
- Implementing data quality and validation logic.
- Working with Delta tables and materialized views.
- Creating analytics-ready Gold datasets.
- Building interactive business intelligence dashboards.
- Translating business questions into data analytics solutions.

## Repository Structure

```text
Subscriber-Usage-Churn-Analytics/
│
├── Dataset/
│   ├── plans.csv
│   ├── subscribers.csv
│   ├── usage.csv
│   └── tickets.csv
│
├── Notebooks/
│   └── my_transformation.py
│
├── Output/
│   ├── gold_churn_summary.xlsx
│   ├── gold_usage_summary.xlsx
│   ├── gold_ticket_summary.xlsx
│   └── gold_churn_drivers.xlsx
│
├── Dashboard/
│   └── dashboard.pdf
│
└── README.md
```

## Important Note

The project uses synthetic telecom data for learning and portfolio demonstration purposes.

Churn driver analysis identifies associations and patterns; it does not establish that support ticket volume or network quality directly causes churn.

## Project Status

Completed – End-to-End Data Engineering and Analytics Portfolio Project.

## Author

**CH. Vinay**

Aspiring Data Analyst | Data Engineering Enthusiast

Skills: Python | SQL | PySpark | Databricks | Power BI | Data Analytics

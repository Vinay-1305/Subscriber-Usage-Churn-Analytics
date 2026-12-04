# Subscriber-Usage-Churn-Analytics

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

###

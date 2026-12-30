# SupplySync – End-to-End Supply Chain Data Engineering Platform

An end-to-end data engineering project simulating an e-commerce supply chain using Python, PySpark, Delta Lake, Apache Airflow and Docker.

## 1. Project Overview

SupplySync is an end-to-end data engineering platform designed to process and transform supply chain data for a simulated e-commerce business.

The platform integrates operational data from suppliers, procurement, inventory and shipments. It implements data ingestion, cleaning, incremental processing, historical tracking, dimensional modelling and workflow orchestration.

**Note:** This is an independent learning project built using synthetic datasets. It simulates an e-commerce supply chain scenario and does not represent an actual internal Myntra system.

## 2. Business Problem

An e-commerce business manages several interconnected supply chain operations:

- Supplier management
- Procurement and purchase orders
- Inventory management
- Shipment tracking and delivery

When this information is maintained across separate datasets, analysing overall supply chain performance becomes difficult.

SupplySync addresses this by building a centralised data pipeline that integrates, cleans, transforms and organises operational data into business-ready datasets.

## 3. Project Objectives

- Build an end-to-end ETL pipeline.
- Implement Bronze, Silver and Gold architecture.
- Use PySpark for data processing.
- Implement Delta Lake for reliable data storage.
- Implement Change Data Capture (CDC).
- Implement SCD Type 1 and Type 2.
- Build a Star Schema data model.
- Automate pipeline execution using Apache Airflow.
- Containerise the environment using Docker.
- Maintain source code using Git and GitHub.

## 4. Technology Stack

| Technology | Purpose |
|---|---|
| Python | Data ingestion and pipeline development |
| SQL | Data querying and transformation logic |
| PySpark | Distributed data processing |
| Delta Lake | ACID transactions and data versioning |
| Apache Airflow | Workflow orchestration |
| Docker | Containerisation |
| Pandas | Data inspection and processing |
| Parquet | Columnar data storage |
| Git | Version control |
| GitHub | Source code management |

## 5. Source Datasets

The project uses four synthetic CSV datasets.

### Supplier Dataset

Contains supplier master information.

Columns:
- supplier_id
- supplier_name
- location
- supplier_rating
- status

### Procurement Dataset

Contains purchase order and procurement information.

Columns:
- purchase_order_id
- supplier_id
- product_id
- quantity
- purchase_date
- total_cost

### Inventory Dataset

Contains product inventory information across warehouses.

Columns:
- inventory_id
- product_id
- warehouse_id
- available_quantity
- reserved_quantity
- last_updated

### Shipment Dataset

Contains shipment and delivery information.

Columns:
- shipment_id
- purchase_order_id
- warehouse_id
- shipment_date
- expected_delivery_date
- actual_delivery_date
- shipment_status

## 6. Project Architecture – Medallion Architecture

### Bronze Layer – Raw Data

The Bronze layer stores ingested source data while preserving the original records.

Activities:
- Read the four source CSV datasets.
- Ingest raw records.
- Preserve duplicate records.
- Store raw datasets in Parquet format.

### Silver Layer – Cleaned Data

The Silver layer contains cleaned and validated datasets.

Activities:
- Remove duplicate records.
- Handle missing values.
- Validate data types.
- Validate supplier ratings and business fields.
- Store cleaned datasets for downstream transformations.

### CDC – Change Data Capture

CDC processing identifies and applies changes to operational records.

Implemented operations:
- Insert new purchase orders.
- Update existing purchase order records.
- Soft delete records using a deletion flag.
- Apply changes using Delta Lake MERGE operations.
- Maintain Delta transaction history.

### SCD Type 1 – Historical Overwrite

SCD Type 1 updates existing dimension records by overwriting previous values.

For example, when a supplier's location changes, the previous location is replaced with the updated location.

### SCD Type 2 – Historical Tracking

SCD Type 2 maintains historical versions of supplier records.

Implemented fields:
- effective_start_date
- effective_end_date
- is_current

When a supplier's tracked attribute changes, the previous record is closed and a new current record is inserted.

### Gold Layer – Business-Ready Data

The Gold layer contains aggregated datasets designed for business analysis.

Four datasets are generated:

1. Supplier Performance
2. Procurement Summary
3. Inventory Summary
4. Shipment Performance

## 7. Dimensional Modelling – Star Schema

The project implements a Star Schema containing four dimension tables and three fact tables.

### Dimension Tables

| Dimension | Description |
|---|---|
| dim_supplier | Supplier information |
| dim_product | Product identifiers |
| dim_warehouse | Warehouse identifiers |
| dim_date | Date dimension |

### Fact Tables

| Fact Table | Description |
|---|---|
| fact_procurement | Procurement transactions |
| fact_inventory | Inventory information |
| fact_shipment | Shipment transactions |

The fact tables connect to relevant dimensions through their keys, providing a structured model for analytical queries.

## 8. Apache Airflow Orchestration

Apache Airflow automates and manages the end-to-end SupplySync pipeline.

DAG name: `supplysync_pipeline`

The DAG coordinates 13 tasks.

Pipeline execution:

1. Bronze Ingestion
2. Silver Cleaning
3. CDC Processing
4. SCD Type 1
5. SCD Type 2
6. Gold Layer
7. Dimension table generation
8. Fact table generation

Task dependencies ensure that upstream transformations complete before downstream processing begins.

## 9. Docker Implementation

Docker is used to run the Apache Airflow environment in containers.

The custom Airflow image includes:
- Java
- PySpark
- Delta Lake
- Pandas

The project directory is mounted into the Airflow containers so that DAGs and transformation scripts can access project files.

## 10. Project Results

### Source and Cleaning Results

| Dataset | Raw Records | Cleaned Records |
|---|---:|---:|
| Supplier | 152 | 150 |
| Procurement | 12,003 | 12,000 |
| Inventory | 24,003 | 24,000 |
| Shipment | 13,958 | 13,955 |

### Procurement Summary

- Total purchase orders: 12,000
- Total quantity: 10,919,049
- Total procurement cost: approximately 36.54 billion

### Inventory Summary

- Total inventory records: 24,000
- Total available quantity: 41,810,157
- Total reserved quantity: 9,457,440
- Low-stock records: 353
- Total warehouses: 20

### Shipment Performance

- Total shipments: 13,955
- Delivered shipments: 9,673
- Delayed shipments: 6,584
- On-time shipments: 3,072
- Delivered without expected date: 17
- Average delivery duration: approximately 8.09 days
- On-time delivery percentage: 31.76%

Shipment classification validation:

Delayed + On-time + Delivered without expected date = Total delivered shipments.

6,584 + 3,072 + 17 = 9,673

**Validation result: PASSED**

### Airflow Execution Results

- Total tasks: 13
- Successful tasks: 13
- Failed tasks: 0

## 11. Project Folder Structure

```text
SupplySync/
│
├── airflow/
│   ├── dags/
│   │   └── supplysync_pipeline.py
│   ├── Dockerfile
│   └── docker-compose.yaml
│
├── data/
│   ├── source/
│   │   ├── supplier.csv
│   │   ├── procurement.csv
│   │   ├── inventory.csv
│   │   └── shipment.csv
│   ├── bronze/
│   ├── silver/
│   └── gold/
│       ├── supplier_performance/
│       ├── procurement_summary/
│       ├── inventory_summary/
│       ├── shipment_performance/
│       └── star_schema/
│
├── src/
│   ├── ingestion/
│   └── transformations/
│
├── .gitignore
├── README.md
└── requirements.txt
```

## 12. Running the Project

### Prerequisites

- Python
- Java
- Docker Desktop
- Git
- Visual Studio Code

### Start the Airflow Environment

Navigate to the Airflow directory:

```powershell
cd E:\SupplySync\airflow
```

Build the custom Docker image:

```powershell
docker compose build
```

Start Airflow services:

```powershell
docker compose up -d
```

Access the Airflow web interface:

```text
http://localhost:8080
```

Open the `supplysync_pipeline` DAG and trigger a DAG run.

Monitor task execution through the Airflow Graph or Grid view.

## 13. Key Data Engineering Concepts Demonstrated

- ETL pipeline development
- Data ingestion
- Data quality and validation
- Medallion Architecture
- Distributed processing using PySpark
- Delta Lake and transaction history
- CDC using Delta MERGE
- SCD Type 1 and Type 2
- Incremental data processing
- Dimensional modelling
- Star Schema
- Workflow orchestration
- Docker containerisation
- Git version control

## 14. Future Enhancements

- Integrate a cloud data platform.
- Add automated data quality testing.
- Implement monitoring and alerting.
- Build BI dashboards for business stakeholders.
- Integrate real-time data ingestion.
- Improve pipeline observability.

## 15. Author

**Deepak A R**

GitHub: https://github.com/Deepaksurekha

Project: SupplySync – End-to-End Supply Chain Data Engineering Platform

---

*Built as an independent Data Engineering learning project using synthetic e-commerce supply chain data.*
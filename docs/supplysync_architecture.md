```mermaid
flowchart TD
    A["Source CSV Files<br/>Supplier, Procurement, Inventory, Shipment"]
    B["Bronze Layer<br/>Raw Data"]
    C["Silver Layer<br/>Cleaned Data"]
    D["CDC Processing<br/>Insert, Update, Soft Delete"]
    E["SCD Type 1 & Type 2<br/>Historical Management"]
    F["Gold Layer<br/>Business Aggregations"]
    G["Star Schema"]

    H["Dimension Tables<br/>Supplier, Product, Warehouse, Date"]
    I["Fact Tables<br/>Procurement, Inventory, Shipment"]

    J["Apache Airflow<br/>13 Task DAG"]
    K["Docker Environment"]

    A --> B --> C --> D --> E --> F --> G
    G --> H
    G --> I

    J -. Orchestrates .-> B
    J -. Orchestrates .-> C
    J -. Orchestrates .-> D
    J -. Orchestrates .-> E
    J -. Orchestrates .-> F
    J -. Orchestrates .-> H
    J -. Orchestrates .-> I
    K --> J
```

# SupplySync – System Architecture

## 1. Architecture Overview

SupplySync is an end-to-end supply chain data engineering platform built using Python, PySpark, Delta Lake, Apache Airflow and Docker.

## 2. Data Flow

Source CSV Files
- Supplier
- Procurement
- Inventory
- Shipment

↓

### Bronze Layer
- Raw data ingestion
- Preserve original records
- Store data in Parquet format

↓

### Silver Layer
- Remove duplicate records
- Handle missing values
- Data type validation
- Data quality checks

↓

### CDC Processing
- Insert new records
- Update existing records
- Soft delete records
- Delta Lake MERGE operations

↓

### SCD Processing
- SCD Type 1: Overwrite existing values
- SCD Type 2: Maintain historical records

↓

### Gold Layer
- Supplier Performance
- Procurement Summary
- Inventory Summary
- Shipment Performance

↓

### Star Schema

Dimension Tables:
- dim_supplier
- dim_product
- dim_warehouse
- dim_date

Fact Tables:
- fact_procurement
- fact_inventory
- fact_shipment

## 3. Orchestration

Apache Airflow orchestrates the complete pipeline through the `supplysync_pipeline` DAG containing 13 tasks.

## 4. Infrastructure

Docker runs the Apache Airflow environment with the required Java, PySpark, Delta Lake and Pandas dependencies.

## 5. Technologies

- Python
- PySpark
- Delta Lake
- Apache Airflow
- Docker
- Parquet
- Git and GitHub

## 6. Execution Result

- Total DAG tasks: 13
- Successful tasks: 13
- Failed tasks: 0
- Shipment validation: PASSED
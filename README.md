# PySpark & dbt Data Engineering Project

An end-to-end data engineering pipeline built with **Databricks, PySpark, Delta Lake, and dbt**, following a Medallion-inspired architecture to ingest, transform, and track historical changes in ride-hailing style data.

## Project Overview

The project combines distributed data processing with SQL-based modeling and historical tracking, organized into three layers:

- **Bronze:** Incremental ingestion of raw CSV data into Delta tables with Spark Structured Streaming.
- **Silver:** Cleaning, deduplication, and Delta Lake upserts with PySpark.
- **Gold:** Historical tracking of dimension and fact data with dbt snapshots.

## Architecture

```text
                 Source Data (CSV)
                        |
                        v
          +-----------------------------+
          |           Bronze            |
          |         Databricks          |
          | Spark Structured Streaming  |
          +-----------------------------+
             |                      |
   customers, drivers,              | trips
   locations, payments,             |
   vehicles                         |
             v                      |
          +-----------------------------+   |
          |           Silver            |   |
          |         Databricks          |   |
          |       PySpark + Delta       |   |
          +-----------------------------+   |
             |                              |
   Dimension snapshots                      |
   (read from Silver)                       v
             |                  +--------------------+
             |                  | dbt incremental    |
             |                  | model: trips       |
             |                  +--------------------+
             |                              |
             |                    FactTrips snapshot
             |                    (read from trips)
             v                              v
          +-----------------------------------------+
          |   dbt snapshots  ->  Gold schema        |
          +-----------------------------------------+
```

The five entities customers, drivers, locations, payments, and vehicles are processed by the Silver notebook, and their dbt snapshots read from the Silver tables. Trips flow from Bronze directly into the dbt incremental model, and the `FactTrips` snapshot is built on top of it.

## Data

The pipeline processes six CSV entities from a ride-hailing style domain. The raw source files are not included in this repository.

| Entity | Description | Key | Notable Columns |
|---|---|---|---|
| `customers` | Customer profile and signup date | `customer_id` | `email`, `phone_number`, `city`, `signup_date` |
| `drivers` | Driver profile, rating, and assigned vehicle | `driver_id` | `vehicle_id`, `driver_rating`, `city` |
| `locations` | City, state, country, and coordinates | `location_id` | `city`, `latitude`, `longitude` |
| `payments` | Payment records linked to trips | `payment_id` | `trip_id`, `customer_id`, `payment_method`, `payment_status`, `amount` |
| `vehicles` | Vehicle attributes | `vehicle_id` | `license_plate`, `make`, `model`, `vehicle_type`, `year` |
| `trips` | Trip events, fare, and status | `trip_id` | `driver_id`, `customer_id`, `vehicle_id`, `fare_amount`, `trip_status` |

Every entity includes a `last_updated_timestamp` column, which drives both the Silver deduplication/upserts and the dbt incremental logic and snapshots.

## Key Features

- **Incremental ingestion** with Spark Structured Streaming and checkpoint-based processing.
- **Reusable PySpark transformation class** that centralizes common data processing logic, reducing code duplication across the five Silver entities.
- **Window-function deduplication** that keeps the latest record per key.
- **Timestamp-based Delta Lake `MERGE` upserts** for new and updated records.
- **Data cleaning and enrichment** (names, phone numbers, email domains, payment status, vehicle make).
- **dbt incremental model** for trips, driven by a unique key and a timestamp watermark.
- **SCD Type 2 historical tracking** with six dbt snapshots.

## Implementation Highlights

### 1. Bronze – Incremental Ingestion

For each of the six entities, the Bronze notebook:

- Reads CSV files from a Unity Catalog Volume, inferring the schema from a batch read.
- Streams the data into Delta tables in the `pysparkdbt.bronze` schema.
- Uses checkpoints to track streaming progress and support incremental ingestion of newly arrived files.

### 2. Silver – Transformation and Upserts

Implemented with PySpark and Delta Lake for customers, drivers, locations, payments, and vehicles.

A reusable `transformations` class encapsulates common operations shared across the five Silver entities:

- `dedup`: Applies Window Functions to retain the latest record per key based on `last_updated_timestamp`.
- `process_timestamp`: Adds a `process_timestamp` column to track when each record was processed.
- `upsert`: Uses Delta Lake `MERGE` to insert new records and update existing ones based on `last_updated_timestamp`.

Entity-specific transformations include extracting email domains, cleaning phone numbers, generating full names, classifying online payment status, and normalizing vehicle make.

This design promotes code reusability, reduces duplication, and maintains consistent processing logic across entities while keeping entity-specific transformations separate.

### 3. dbt – Modeling and Historical Tracking

- **`trips` incremental model:** Built from the Bronze trips source, using `trip_id` as the unique key and `last_updated_timestamp` for incremental filtering. It is configured under the Silver schema.
- **Snapshots (SCD Type 2):** `DimCustomer`, `DimLocations`, `DimDrivers`, `DimPayments`, `DimVehicles`, and `FactTrips` use the timestamp strategy on `last_updated_timestamp` and write to the Gold schema.
- **Custom schema macro:** A `generate_schema_name` macro controls the target schema names.

## Technologies Used

- **Python, SQL**
- **Apache Spark / PySpark** (including Structured Streaming)
- **Databricks** and **Unity Catalog Volumes**
- **Delta Lake**
- **dbt**
- **Git & GitHub**

## Project Structure

```text
PySpark-dbt-Data-Engineering-Project/
│
├── databricks/
│   └── notebooks/
│       ├── bronze/
│       │   └── Bronze_Ingestion.ipynb
│       └── silver/
│           └── Silver_Transformation.ipynb
│
├── dbt/
│   ├── models/
│   │   ├── silver/
│   │   │   └── trips.sql
│   │   └── sources/
│   │       └── sources.yml
│   ├── snapshots/
│   │   ├── SCDs.yml
│   │   └── fact.yml
│   ├── macros/
│   │   └── generate_custom_schema.sql
│   ├── dbt_project.yml
│   └── .gitignore
│
└── README.md
```

## Execution Workflow

**Prerequisites:** a Databricks workspace with the source CSV files in a Unity Catalog Volume, and a dbt connection to Databricks defined in a profile named `default` (connection settings are intentionally not stored in this repository).

```bash
git clone https://github.com/jehadamjad/PySpark-dbt-Data-Engineering-Project.git
cd PySpark-dbt-Data-Engineering-Project
```

1. Run the Bronze ingestion notebook.
2. Run the Silver transformation notebook.
3. Run the dbt project:

```bash
cd dbt
dbt run
dbt snapshot
```

## Author

**Jehad Amjad**

Computer Science Student | Aspiring Data Engineer

[GitHub](https://github.com/jehadamjad)

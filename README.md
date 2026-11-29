# End-to-End FMCG Data Engineering Project

This repository contains a Databricks Lakehouse implementation for an FMCG/consumer analytics data pipeline. It ingests CSV files from Amazon S3, cleans and enriches the data through bronze, silver, and gold layers, and publishes dimension and fact tables in Unity Catalog.

The project demonstrates Delta tables, medallion architecture, Databricks widgets, Delta Change Data Feed, incremental fact loading, file movement after ingestion, and merges from child-company gold tables into parent-company tables.

## Architecture

![Project architecture](https://github.com/user-attachments/assets/3dd22576-63e8-4cef-9656-e6eea80e073a)

```text
S3: s3://sportsbar-hp/
├── Customers/*.csv
├── products/*.csv
├── gross_price/*.csv
└── orders/
    ├── landing/*.csv
    └── processed/*.csv

Unity Catalog
└── catalog: fmcg
    ├── bronze  # Raw CSV data plus ingestion metadata
    ├── silver  # Cleaned, deduplicated, and enriched data
    └── gold
        ├── dim_customers
        ├── dim_products
        ├── dim_gross_price
        ├── dim_date
        ├── sb_dim_*
        └── sb_fact_orders
```

The notebooks use `fmcg` as the default catalog and `bronze`, `silver`, and `gold` as the three schemas.

## Data Flow

```text
CSV in S3
  -> Bronze (Delta table; append for orders, overwrite for dimensions)
  -> Silver (cleaning, validation, deduplication, joins)
  -> Child gold staging table (sb_dim_* or sb_fact_*)
  -> Parent gold table (dim_* or fact_orders)
```

### Dimension pipeline

1. **Customers** loads `s3://sportsbar-hp/Customers/*.csv`.
2. **Products** loads `s3://sportsbar-hp/products/*.csv`.
3. **Gross price** loads `s3://sportsbar-hp/gross_price/*.csv`.
4. Each notebook writes raw data to bronze, cleans and enriches it in silver, creates a gold staging table, and merges the staging rows into the corresponding parent gold dimension.

### Fact pipeline

1. The orders notebook reads CSV files from `s3://sportsbar-hp/orders/landing/`.
2. Every loaded batch is appended to `fmcg.bronze.orders`.
3. The input files are moved to `s3://sportsbar-hp/orders/processed/`.
4. Orders are cleaned and enriched with `product_code` from `fmcg.silver.products`.
5. Clean orders are merged into `fmcg.silver.orders`.
6. The selected fact columns are merged into `fmcg.gold.sb_fact_orders`.
7. The child fact is aggregated by month, product, and customer and merged into `fmcg.gold.fact_orders`.

## Repository Layout

| Path | Purpose |
|---|---|
| `Consolidated_Pipeline/1_setup/setup_catalogs.ipynb` | Creates the `fmcg` catalog and bronze/silver/gold schemas. |
| `Consolidated_Pipeline/1_setup/dim_date_table_creation.ipynb` | Creates the month-level `fmcg.gold.dim_date` table. |
| `Consolidated_Pipeline/2.dimention_data_processing/1_customer_data_processing.ipynb` | Builds customer bronze, silver, and gold tables. |
| `Consolidated_Pipeline/2.dimention_data_processing/2_products_data_processing.ipynb` | Builds product bronze, silver, and gold tables. |
| `Consolidated_Pipeline/2.dimention_data_processing/3_pricing_data_processing.ipynb` | Builds gross-price bronze, silver, and gold tables. |
| `Consolidated_Pipeline/3.fact_data_processing/1_full_load.ipynb` | Ingests and consolidates order facts. |

> The repository directory is named `dimention_data_processing`; this is a preserved path typo, not a `dimension` folder.

## Notebook Details

### 1. Catalog setup

`setup_catalogs.ipynb` executes Unity Catalog DDL:

- Creates catalog `fmcg`
- Creates `fmcg.bronze`
- Creates `fmcg.silver`
- Creates `fmcg.gold`

### 2. Date dimension

`dim_date_table_creation.ipynb` generates one row per month from `2024-01-01` through `2025-12-01`.

It writes `fmcg.gold.dim_date` as a Delta table with:

- `month_start_date`
- `date_key` (`yyyyMM`, stored as an integer)
- `year`
- `month_name`
- `month_short_name`
- `quarter`
- `year_quarter`

### 3. Customer dimension

The customer pipeline reads CSVs under `s3://sportsbar-hp/Customers/`, then:

- Adds `read_timestamp`, `_metadata.file_name`, and `_metadata.file_size`
- Enables Delta Change Data Feed on bronze/silver/gold tables
- Removes duplicate `customer_id` values
- Trims customer names
- Normalizes misspelled cities
- Replaces missing cities using confirmed customer-specific corrections
- Casts `customer_id` to string
- Adds `customer`, `market`, `platform`, and `channel`
- Writes `fmcg.gold.sb_dim_customers`
- Merges by `customer_code` into `fmcg.gold.dim_customers`

### 4. Product dimension

The product pipeline reads `s3://sportsbar-hp/products/*.csv`, then:

- Removes duplicate `product_id` values
- Normalizes category capitalization
- Corrects the `Protien` spelling
- Adds `division` based on category
- Extracts the variant from parentheses in the product name
- Creates a deterministic 256-bit product code from `product_name`
- Falls back to `product_id = 999999` when an ID is not numeric
- Writes `fmcg.gold.sb_dim_products`
- Merges by `product_code` into `fmcg.gold.dim_products`

### 5. Gross-price dimension

The gross-price pipeline reads `s3://sportsbar-hp/gross_price/*.csv`, then:

- Parses dates in four supported formats
- Converts valid numeric prices to double
- Converts negative prices to positive values
- Replaces invalid prices with `0`
- Inner joins with `fmcg.silver.products` to obtain `product_code`
- Writes `fmcg.gold.sb_dim_gross_price`
- Finds the latest monthly price per product and year
- Uses a non-zero price in preference to a zero price
- Writes the result to `fmcg.gold.dim_gross_price`

### 6. Order fact

The orders pipeline:

- Reads all CSV files from `s3://sportsbar-hp/orders/landing/`
- Appends raw rows to `fmcg.bronze.orders`
- Moves each source file to `s3://sportsbar-hp/orders/processed/`
- Filters null quantities
- Replaces invalid customer IDs with `999999`
- Removes weekday prefixes from order dates
- Parses dates in four supported formats
- Removes duplicate order rows
- Joins with `fmcg.silver.products`
- Merges into `fmcg.silver.orders`
- Creates `fmcg.gold.sb_fact_orders`
- Aggregates child facts to month start, product, and customer
- Merges monthly values into `fmcg.gold.fact_orders`

## Output Tables

| Layer | Table | Primary purpose |
|---|---|---|
| Bronze | `fmcg.bronze.Customers` | Raw customer CSV data |
| Silver | `fmcg.silver.Customers` | Clean customer data |
| Gold | `fmcg.gold.sb_dim_Customers` | Customer staging data |
| Gold | `fmcg.gold.dim_customers` | Consolidated customer dimension |
| Bronze | `fmcg.bronze.products` | Raw product CSV data |
| Silver | `fmcg.silver.products` | Clean product data |
| Gold | `fmcg.gold.sb_dim_products` | Product staging data |
| Gold | `fmcg.gold.dim_products` | Consolidated product dimension |
| Bronze | `fmcg.bronze.gross_price` | Raw gross-price CSV data |
| Silver | `fmcg.silver.gross_price` | Enriched gross-price data |
| Gold | `fmcg.gold.sb_dim_gross_price` | Gross-price staging data |
| Gold | `fmcg.gold.dim_gross_price` | Latest price per product and year |
| Gold | `fmcg.gold.dim_date` | Month-level date dimension |
| Bronze | `fmcg.bronze.orders` | Append-only order landing data |
| Silver | `fmcg.silver.orders` | Clean and joined order data |
| Gold | `fmcg.gold.sb_fact_orders` | Child-company order fact |
| Gold | `fmcg.gold.fact_orders` | Consolidated monthly order fact |

The table names preserve the exact capitalization used in the notebooks. `Customers` is the customer bronze/silver name, while the gold staging table is `sb_dim_Customers` and the consolidated dimension is lowercase `dim_customers`.

## Prerequisites

- A Databricks workspace with Unity Catalog enabled
- A Databricks SQL/Python runtime with Delta Lake support
- Permission to create a catalog and schemas
- Read access to `s3://sportsbar-hp/`
- Write access to the same S3 location for order file movement
- Permission to create and merge Delta tables in `fmcg`
- S3 credentials or an external-location configuration available in Databricks

No `requirements.txt`, local Python package manifest, or standalone Spark application is included. These notebooks are designed for Databricks and depend on Databricks widgets, `dbutils`, Unity Catalog, Spark, and Delta Lake.

## Running the Pipeline

1. Import the repository notebooks into a Databricks workspace.
2. Attach each notebook to a cluster/runtime that supports Unity Catalog and Delta Lake.
3. Create or verify access to `s3://sportsbar-hp/`.
4. Run `setup_catalogs.ipynb`.
5. Run `dim_date_table_creation.ipynb`.
6. Run the dimension notebooks:
   - `1_customer_data_processing.ipynb`
   - `2_products_data_processing.ipynb`
   - `3_pricing_data_processing.ipynb`
7. Run `1_full_load.ipynb` for order ingestion and consolidation.

The notebooks expose catalog and data-source widgets. The defaults are:

| Notebook | Widget | Default |
|---|---|---|
| Customer | `catalog` | `fmcg` |
| Customer | `data_source` | `Customers` |
| Product | `catalog` | `fmcg` |
| Product | `data_source` | `products` |
| Gross price | `catalog` | `fmcg` |
| Gross price | `data_source` | `gross_price` |
| Orders | `catalog` | `fmcg` |
| Orders | `data_source` | `orders` |

Change these widgets only if the corresponding Unity Catalog or S3 object names were also changed.

## Important Behavior and Assumptions

- **Source paths are hard-coded** to the `sportsbar-hp` S3 bucket.
- **Dimension source tables are overwritten** in bronze and staging tables.
- **Order facts are append-only** in bronze and use Delta merge logic downstream.
- **Landing files are moved after ingestion** to the processed directory.
- **The processed-directory move is not transactional** with the Delta append. Validate that a run succeeded before replaying or restoring files.
- **The gross-price pipeline drops rows** that cannot be joined to `fmcg.silver.products`.
- **The product pipeline is required before pricing and order enrichment**, because both pipelines obtain `product_code` from `fmcg.silver.products`.
- **Bronze and major gold/silver tables enable Change Data Feed**; confirm CDF behavior is supported and configured for the Delta runtime.
- **The date dimension is fixed** to January 2024 through December 2025. Update `start_date` and `end_date` when a different reporting period is required.
- **Customer-specific city corrections** are embedded in the customer notebook and reflect business-confirmed values.
- **No automated tests or CI workflows** are included in the repository.

## Validation

The setup and fact notebooks include useful sanity checks:

- `setup_catalogs.ipynb` verifies the consolidated fact row count
- Dimension notebooks print schemas and counts
- The gross-price notebook reports matched and unmatched product counts
- The order notebook prints bronze/silver/fact counts and date ranges
- SQL can inspect:

```sql
SELECT * FROM fmcg.gold.dim_customers;
SELECT * FROM fmcg.gold.dim_products;
SELECT * FROM fmcg.gold.dim_gross_price;
SELECT * FROM fmcg.gold.dim_date;
SELECT * FROM fmcg.gold.fact_orders;
```

# End-to-End FMCG Data Engineering Project

## Interview Preparation Guide

**Candidate:** hruthik733  
**Technology focus:** Databricks, PySpark, Delta Lake, Unity Catalog, S3, Medallion Architecture

---

## 1. Project in One Minute

“I built an end-to-end FMCG data pipeline in Databricks using the medallion architecture. CSV source files are stored in S3, loaded into Unity Catalog as raw bronze Delta tables, cleaned and joined in silver, and consolidated into gold dimension and fact tables.

The project has customer, product, gross-price, date, and order pipelines. It creates a customer dimension, product dimension, annual price dimension, date dimension, and monthly consolidated fact table. Delta Lake merges are used to update parent tables, and order files move from a landing directory to a processed directory after ingestion.

The main technologies are PySpark, Delta Lake, Unity Catalog, Databricks widgets, S3, and Databricks SQL.”

---

## 2. Business Problem

An FMCG organization receives data for customers, products, gross prices, and orders. The parent company needs a consistent analytical model that combines child-company data:

- Which customer purchased which product?
- How many units were sold?
- What was the gross price?
- At what month and year did the sale occur?
- How can the parent company consolidate the latest child-company records?

The gold model organizes this information into dimensions and a fact table for reporting and analytics.

---

## 3. Architecture

```text
S3 source bucket
    |
    | Customers, products, gross_price, orders/landing
    v
Bronze: raw records
    |
    | validation, cleaning, deduplication
    v
Silver: standardized and enriched records
    |
    | staging and transformations
    v
Gold: dimensions and child fact
    |
    | Delta MERGE
    v
Parent gold model:
dim_customers, dim_products, dim_gross_price,
dim_date, fact_orders
```

The Unity Catalog structure is:

```text
fmcg
├── bronze
├── silver
└── gold
```

The default S3 location is `s3://sportsbar-hp/`.

---

## 4. Repository Walkthrough

| File | Responsibility |
|---|---|
| `1_setup/setup_catalogs.ipynb` | Creates the Unity Catalog catalog and schemas |
| `1_setup/dim_date_table_creation.ipynb` | Creates a month-level date dimension |
| `2.dimention_data_processing/1_customer_data_processing.ipynb` | Builds the customer dimension |
| `2.dimention_data_processing/2_products_data_processing.ipynb` | Builds the product dimension |
| `2.dimention_data_processing/3_pricing_data_processing.ipynb` | Builds the gross-price dimension |
| `3.fact_data_processing/1_full_load.ipynb` | Loads and consolidates order facts |

The folder name `dimention_data_processing` contains a spelling mistake. It is used as-is in the repository.

---

## 5. Step-by-Step Execution

### Step 1: Catalog setup

`setup_catalogs.ipynb` runs:

```sql
CREATE CATALOG IF NOT EXISTS fmcg;
CREATE SCHEMA IF NOT EXISTS fmcg.bronze;
CREATE SCHEMA IF NOT EXISTS fmcg.silver;
CREATE SCHEMA IF NOT EXISTS fmcg.gold;
USE CATALOG fmcg;
```

**Interview explanation:** Unity Catalog provides centralized namespace, governance, and table discovery. Bronze, silver, and gold are separate schemas that represent data maturity.

### Step 2: Date dimension

The date notebook generates month-start dates from `2024-01-01` through `2025-12-01`.

Relevant fields:

- `month_start_date`
- `date_key = yyyyMM`
- `year`
- `month_name`
- `month_short_name`
- `quarter`
- `year_quarter`

**Interview explanation:** The fact table stores month-start dates, so a month-level date dimension supports consistent reporting and time filtering.

### Step 3: Customer dimension

Source: `s3://sportsbar-hp/Customers/*.csv`

Processing:

1. Read the CSV with a header and inferred schema.
2. Add ingestion metadata: read timestamp, file name, and file size.
3. Write the raw records to `fmcg.bronze.Customers`.
4. Deduplicate using `customer_id`.
5. Trim customer names.
6. Normalize misspelled city names.
7. Replace invalid cities with `NULL` or known customer-city mappings.
8. Cast `customer_id` to string.
9. Create `customer = customer_name-city`.
10. Add static attributes: India, Sports Bar, and Acquisition.
11. Write `fmcg.silver.Customers`.
12. Select analytical columns into `fmcg.gold.sb_dim_Customers`.
13. Merge the staging rows into `fmcg.gold.dim_customers`.

**Merge key:** `customer_code = customer_id`

**Interview explanation:** Customer data is cleaned twice conceptually: generic transformations in silver and business-confirmed city corrections. The staging table separates child-company processing from the consolidated parent dimension.

### Step 4: Product dimension

Source: `s3://sportsbar-hp/products/*.csv`

Processing:

1. Read and add ingestion metadata.
2. Write raw data to `fmcg.bronze.products`.
3. Deduplicate by `product_id`.
4. Standardize category capitalization.
5. Replace `Protien` with `Protein`.
6. Map categories to divisions.
7. Extract a variant from text inside parentheses.
8. Create `product_code` using SHA-256 over `product_name`.
9. Replace invalid product IDs with `999999`.
10. Write `fmcg.silver.products`.
11. Write `fmcg.gold.sb_dim_products`.
12. Merge into `fmcg.gold.dim_products`.

**Merge key:** `product_code`

Category examples:

- Energy Bars and Protein Bars -> Nutrition Bars
- Granola and Cereals -> Breakfast Foods
- Recovery Dairy -> Dairy and Recovery
- Healthy Snacks -> Healthy Snacks
- Electrolyte Mix -> Hydration and Electrolytes

**Interview explanation:** SHA-256 creates a deterministic, content-derived product key. The hash is not a database surrogate key with identity or sequence behavior; it is a stable business key generated from the product name.

### Step 5: Gross-price dimension

Source: `s3://sportsbar-hp/gross_price/*.csv`

Processing:

1. Read the CSV and capture ingestion metadata.
2. Write raw data to `fmcg.bronze.gross_price`.
3. Parse the month with multiple date formats.
4. Validate gross price values.
5. Convert valid negative prices to positive values.
6. Replace invalid numeric values with zero.
7. Inner join with `fmcg.silver.products` to obtain `product_code`.
8. Write `fmcg.silver.gross_price`.
9. Derive the year.
10. Write `fmcg.gold.sb_dim_gross_price`.
11. Select one price per `product_code` and year.
12. Prefer the latest non-zero price over a zero price.
13. Merge into `fmcg.gold.dim_gross_price`.

**Supported date formats:**

- `yyyy/MM/dd`
- `dd/MM/yyyy`
- `yyyy-MM-dd`
- `dd-MM-yyyy`

**Interview explanation:** Inner join records only products that exist in the product silver table. The project reports unmatched rows separately, but unmatched gross-price rows are not inserted into the joined silver table.

### Step 6: Order fact

Source: `s3://sportsbar-hp/orders/landing/*.csv`

Processing:

1. Read all CSV files in the landing directory.
2. Add ingestion timestamp and file metadata.
3. Append raw records to `fmcg.bronze.orders`.
4. Move every source file to `s3://sportsbar-hp/orders/processed/`.
5. Filter out rows with null `order_qty`.
6. Replace invalid customer IDs with `999999`.
7. Remove weekday prefixes from date strings.
8. Parse dates with multiple formats.
9. Deduplicate by order ID, date, customer, product, and quantity.
10. Cast `product_id` to string.
11. Join with `fmcg.silver.products` to obtain `product_code`.
12. Merge clean orders into `fmcg.silver.orders`.
13. Select fact fields and merge into `fmcg.gold.sb_fact_orders`.
14. Aggregate the child fact by month start, product, and customer.
15. Merge monthly results into `fmcg.gold.fact_orders`.

**Silver fact grain:**

```text
order_id
order_placement_date
customer_id
product_code
order_qty
```

**Gold consolidated fact grain:**

```text
month_start
product_code
customer_code
sold_quantity
```

**Interview explanation:** Bronze preserves raw batches, silver creates the cleaned order model, and gold creates reporting-ready aggregated facts.

---

## 6. Delta Lake Concepts Used

### Delta tables

The notebooks use `format("delta")` and `saveAsTable(...)`, storing reliable ACID table state behind Unity Catalog names.

### Delta Change Data Feed

Bronze and major silver/gold tables enable:

```python
delta.enableChangeDataFeed = "true"
```

**Interview explanation:** Change Data Feed records row-level changes for downstream incremental consumers. It is useful for CDC-style integration, but the project also demonstrates explicit Delta merges.

### Delta MERGE

The notebooks use `DeltaTable.forName(...).merge(...)` to:

- Insert new rows
- Update matching rows
- Avoid full replacement of a consolidated parent table

Example pattern:

```python
delta_table.alias("target").merge(
    source=df_source.alias("source"),
    condition="target.key = source.key"
) \
.whenMatchedUpdateAll() \
.whenNotMatchedInsertAll() \
.execute()
```

**Interview explanation:** A merge is suited to slowly changing dimensions and consolidated child-to-parent loads.

### Append versus overwrite

- Bronze orders: append, because each batch is a new landing load.
- Dimension bronze and staging tables: overwrite, because source notebooks rebuild the current dataset.
- Silver dimensions: overwrite, followed by merge into the parent gold table.

---

## 7. S3 File Movement

The order pipeline does not use a managed connector or an orchestration tool. It uses Databricks utilities:

```python
files = dbutils.fs.ls(landing_path)

for file_info in files:
    dbutils.fs.mv(
        file_info.path,
        f"{processed_path}/{file_info.name}",
        True
    )
```

**Interview explanation:** The landing directory is the intake queue, and the processed directory is the archive. The notebook moves each file after appending it to bronze.

**Important limitation:** Moving files is separate from the Delta transaction. If a notebook fails after bronze write but before file movement, replay can duplicate bronze rows. The destination move and Delta commit need an idempotent design or orchestration-level replay protection.

---

## 8. Parent and Child Company Model

Dimensions use a staging pattern:

```text
child:
gold.sb_dim_customers
gold.sb_dim_products
gold.sb_dim_gross_price

parent:
gold.dim_customers
gold.dim_products
gold.dim_gross_price
```

The fact pipeline uses:

```text
child gold.sb_fact_orders
        |
        v
monthly aggregation
        |
        v
parent gold.fact_orders
```

**Interview explanation:** This is a simplified multi-company consolidation model. The child table represents the source company, and the parent table represents the consolidated reporting model.

---

## 9. Data Quality and Validation

Validation performed in the repository:

- Customer duplicate-count check
- Customer and city distinct-value checks
- Product duplicate-count check
- Product category distinct-value checks
- Gross-price matched-versus-unmatched product counts
- Order bronze, silver, and fact counts
- Minimum and maximum order dates
- Final fact table and row-count queries

**Interview explanation:** The repository uses exploratory notebook checks, `count()`, `distinct()`, `show()`, and display commands. It does not contain a formal testing framework.

---

## 10. Example Interview Questions

### Q1: Why did you use a medallion architecture?

**Answer:** It separates raw ingestion, trusted transformation, and analytics-ready output. Bronze preserves source data, silver creates standardized records, and gold provides stable dimensions and facts.

### Q2: What is the role of bronze?

**Answer:** Bronze receives raw CSV data with ingestion metadata and enables traceability to source files. It is not the final reporting layer.

### Q3: What is the role of silver?

**Answer:** Silver applies deduplication, validation, normalization, joins, and business corrections. It is the trusted data preparation layer.

### Q4: What is the role of gold?

**Answer:** Gold contains reporting-ready staging and consolidated dimensions and facts. The parent fact is aggregated to a monthly grain.

### Q5: Why is the fact table grouped monthly?

**Answer:** The project defines the parent gold fact at month start, product, and customer grain. This makes monthly sales reporting consistent and reduces the number of daily order rows.

### Q6: How does the pipeline handle duplicate customers?

**Answer:** It groups or drops duplicates based on `customer_id`, because `customer_id` is the customer identity used by downstream fact joins.

### Q7: How are product IDs handled?

**Answer:** Numeric IDs remain strings; invalid IDs are assigned `999999`. A product code is created with SHA-256 from the product name, and fact joins use `product_code`.

### Q8: How are dates handled?

**Answer:** The project removes weekday prefixes and tries multiple formats using `try_to_date`/`coalesce`. The date dimension is separately generated at month start.

### Q9: Why Delta MERGE instead of overwrite?

**Answer:** Merge preserves and updates parent records while inserting new child records. It avoids replacing the complete consolidated table and supports incremental updates.

### Q10: What is Change Data Feed used for?

**Answer:** CDF allows downstream consumers to see changed rows in Delta tables. Here it is enabled on key bronze, silver, and gold tables.

### Q11: What happens if a landing file is replayed?

**Answer:** Bronze appends every replayed batch, which may duplicate raw rows. Silver deduplicates and merge logic uses keys to reduce downstream duplicate effects. A stronger design would add file-idempotency tracking or incremental file discovery.

### Q12: What is a limitation of this pipeline?

**Answer:** It depends on hard-coded S3 paths, uses notebook execution instead of a production scheduler, has no formal tests or orchestration dependencies, moves files outside a Delta transaction, and has limited schema and quarantine handling.

### Q13: How would you improve it?

**Answer:** Add a Databricks job or workflow, Auto Loader or structured streaming, explicit schemas, Auto Loader file tracking, watermarks, data-quality expectations, quarantine tables, secrets/external locations, parameterization, table constraints, tests, monitoring, and CI/CD.

### Q14: What is the difference between staging and parent gold tables?

**Answer:** Staging tables such as `sb_dim_*` and `sb_fact_orders` contain child-processed output. Parent gold tables such as `dim_*` and `fact_orders` contain the consolidated data model.

### Q15: How are invalid or missing gross prices handled?

**Answer:** Invalid text is replaced with zero, negative values are converted to positive values, and latest-price selection prioritizes non-zero values.

---

## 11. Stronger Production Design

If asked “How would you make this production-ready?”, describe these improvements:

### Ingestion

- Use Databricks Auto Loader for incremental S3 discovery.
- Use schema hints or explicit schemas.
- Track file status and load metadata.
- Add a replay-safe ingestion ID.

### Orchestration

- Create a Databricks Workflow with dependency edges.
- Run catalog setup and date creation before dimensions.
- Run product processing before gross price and orders.
- Run orders after both dimensions are updated.
- Add retry policies and alerting.

### Data quality

- Add Databricks Expectations or DLT constraints.
- Reject or quarantine invalid customer, product, date, quantity, and price records.
- Use uniqueness checks for dimension keys.
- Reconcile bronze row counts with silver and gold counts.

### Reliability

- Make file movement idempotent.
- Avoid moving files until table commits succeed.
- Record landing-file status.
- Use merge keys and deduplication rules.
- Implement backfills and reruns.

### Security

- Replace direct S3 assumptions with Unity Catalog external locations.
- Store credentials in Databricks Secrets or a cloud credential mechanism.
- Apply catalog, schema, and table grants.
- Avoid hard-coded credentials.

### Operations

- Add job/run IDs to audit tables.
- Track start time, end time, source count, loaded count, rejected count, and status.
- Add dashboards or alerts for failed jobs and quality thresholds.
- Add CI/CD and notebook tests.

---

## 12. Model Summary

### Dimensions

| Dimension | Key | Source |
|---|---|---|
| `dim_customers` | `customer_code` | Customer CSV |
| `dim_products` | `product_code` | Product CSV |
| `dim_gross_price` | `product_code` + `year` | Gross-price CSV |
| `dim_date` | `date_key` | Generated month sequence |

### Fact

| Fact | Grain | Measures |
|---|---|---|
| `sb_fact_orders` | Order row | `sold_quantity` |
| `fact_orders` | Month, product, customer | Summed `sold_quantity` |

---

## 13. 30-Second Project Summary

“This project implements an FMCG Lakehouse pipeline. CSV files in S3 enter Unity Catalog bronze tables, are standardized in silver, and are published as gold dimensions and facts. Customer, product, price, and order data are cleaned with PySpark, stored as Delta tables, and consolidated using Delta MERGE operations. The final output includes customer, product, price, date, and monthly order facts.”

---

## 14. 2-Minute Project Summary

“I used Databricks and Unity Catalog to build a medallion pipeline for FMCG data. The setup creates bronze, silver, and gold schemas in the `fmcg` catalog.

Customer and product notebooks ingest CSV files from S3, preserve raw data in bronze, clean and deduplicate records in silver, and merge child staging dimensions into parent gold dimensions. The product key is a SHA-256 hash of the product name, while gross-price records are joined to products and reduced to the latest non-zero yearly price.

The order pipeline reads CSV files from an S3 landing directory, appends them to a bronze Delta table, and moves them to a processed directory. It cleans dates and IDs, deduplicates orders, joins product codes, and creates child gold facts.

Finally, it aggregates child facts by month, product, and customer and merges them into the parent `fact_orders` table. The project demonstrates PySpark, Delta Lake, Change Data Feed, Unity Catalog, and Delta MERGE, and it could be productionized with Auto Loader, Databricks Workflows, expectations, audits, and replay-safe file tracking.”

---

## 15. Final Interview Checklist

Be able to explain:

- Why bronze, silver, and gold are separate
- How the source files enter S3 and Databricks
- What every dimension key represents
- Why the fact is monthly
- How Delta merges update parent tables
- How file movement works
- What Change Data Feed is
- How duplicates and invalid values are handled
- Where the pipeline can fail
- How you would make the pipeline incremental and production-ready

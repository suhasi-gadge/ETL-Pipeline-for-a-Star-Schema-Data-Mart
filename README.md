# ETL Pipeline for an E-commerce Star Schema Data Mart

A single-file Python ETL pipeline that loads the **UCI "Online Retail"**
dataset into a star-schema data mart hosted in an in-memory SQLite database,
then runs an analytical query against it.

## Star schema

```
                         +--------------+
                         |   dim_date   |
                         +--------------+
                                |
        +-------------+         |         +--------------+
        | dim_product |---- fact_sales ---| dim_customer |
        +-------------+         |         +--------------+
                                |
                            (measures:
                             quantity,
                             unit_price,
                             total_amount)
```

| Table          | Type      | Grain / purpose                                    |
| -------------- | --------- | -------------------------------------------------- |
| `fact_sales`   | Fact      | One row per invoice line item                      |
| `dim_product`  | Dimension | `stock_code`, `description`, derived `category`    |
| `dim_customer` | Dimension | `customer_id`, `country`                           |
| `dim_date`     | Dimension | `date_key` (YYYYMMDD), year/quarter/month/day/dow  |

All dimensions use surrogate integer keys. Referential integrity is enforced
both in pandas (before INSERT) and by SQLite (`REFERENCES` + `PRAGMA
foreign_keys = ON`).

## Pipeline stages

1. **Extract** &mdash; downloads `Online Retail.xlsx` from the UCI Machine
   Learning Repository (`id=352`). If the network is unreachable, falls back
   to a deterministic synthetic generator so the script is always runnable.
2. **Transform** &mdash; data cleaning and validation:
   - strip whitespace from text columns
   - drop rows with missing `CustomerID` or `Description`
   - coerce dtypes (`InvoiceDate -> datetime`, `Quantity -> int`, ...)
   - drop cancellations (invoices starting with `C`)
   - drop non-positive quantities and prices
   - drop exact duplicates
   - compute `total_amount = quantity * unit_price`
   - derive `category` from product descriptions via keyword rules
   - build surrogate keys for each dimension
   - check referential integrity from fact &rarr; dimensions
3. **Load** &mdash; runs `CREATE TABLE` DDL, bulk-inserts the four tables, and
   verifies post-load row counts.
4. **Analyze** &mdash; runs an analytical SQL query joining the fact with all
   three dimensions:

   ```sql
   SELECT d.year, d.month_name, p.category,
          COUNT(DISTINCT f.invoice_no) AS orders,
          SUM(f.quantity)              AS units_sold,
          ROUND(SUM(f.total_amount),2) AS revenue
   FROM   fact_sales   f
   JOIN   dim_product  p ON p.product_key  = f.product_key
   JOIN   dim_date     d ON d.date_key     = f.date_key
   JOIN   dim_customer c ON c.customer_key = f.customer_key
   GROUP BY d.year, d.month, p.category
   ORDER BY revenue DESC
   LIMIT 25;
   ```

## Usage

```bash
# Default: download UCI dataset, load into in-memory SQLite, print query results
python etl_star_schema.py

# Persist the mart to disk instead of memory
python etl_star_schema.py --db mart.db

# Run without network access (uses synthetic generator)
python etl_star_schema.py --offline

# Cap the number of source rows for a quick test
python etl_star_schema.py --limit 50000
```

## Requirements

- Python 3.9+
- `pandas`
- `openpyxl` (only needed when downloading the real UCI `.xlsx`)

```bash
pip install pandas openpyxl
```

## Data source

UCI Machine Learning Repository &mdash; Online Retail (`id=352`),
Chen, D. (2015), CC&nbsp;BY&nbsp;4.0.
<https://archive.ics.uci.edu/dataset/352/online+retail>

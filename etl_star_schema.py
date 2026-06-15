#!/usr/bin/env python3
"""
etl_star_schema.py
==================

ETL pipeline that loads the UCI "Online Retail" e-commerce dataset
into a star-schema data mart hosted in an in-memory SQLite database,
then runs an analytical query against it.

Star schema
-----------

                    +--------------+
                    |   dim_date   |
                    +--------------+
                           |
    +-------------+        |        +-------------+
    | dim_product |--- fact_sales ---| dim_customer|
    +-------------+        |        +-------------+
                           |
                       (measures:
                        quantity,
                        unit_price,
                        total_amount)

Pipeline stages
---------------
    1. EXTRACT   - download dataset (UCI -> Excel) with synthetic fallback.
    2. TRANSFORM - clean & validate, derive product category and a
                   date dimension, build surrogate keys.
    3. LOAD      - create star-schema DDL and INSERT into SQLite.
    4. ANALYZE   - run an analytical SQL query that joins the fact
                   with all three dimensions.

Usage
-----
    python etl_star_schema.py                 # use in-memory SQLite
    python etl_star_schema.py --db mart.db    # persist to file
    python etl_star_schema.py --offline       # skip download, use synthetic data
    python etl_star_schema.py --limit 50000   # cap input rows for speed
"""

from __future__ import annotations

import argparse
import io
import logging
import random
import sqlite3
import sys
import urllib.error
import urllib.request
from datetime import datetime, timedelta
from typing import Optional, Tuple

import pandas as pd

# ---------------------------------------------------------------------------
# Configuration & logging
# ---------------------------------------------------------------------------

# Primary source: UCI Machine Learning Repository (Online Retail, ID 352).
# Secondary: a Kaggle-style HTTPS mirror sometimes used in tutorials.
DATA_SOURCES = [
    "https://archive.ics.uci.edu/ml/machine-learning-databases/00352/Online%20Retail.xlsx",
    "https://archive.ics.uci.edu/static/public/352/online+retail.zip",
]

REQUIRED_COLUMNS = [
    "InvoiceNo", "StockCode", "Description", "Quantity",
    "InvoiceDate", "UnitPrice", "CustomerID", "Country",
]

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("etl")


# ---------------------------------------------------------------------------
# 1. EXTRACT
# ---------------------------------------------------------------------------

def _download(url: str, timeout: int = 60) -> bytes:
    """HTTP GET that mimics a browser UA so UCI doesn't 403 us."""
    req = urllib.request.Request(
        url,
        headers={"User-Agent": "Mozilla/5.0 (compatible; ETL-Demo/1.0)"},
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read()


def extract_from_uci() -> Optional[pd.DataFrame]:
    """Try each known UCI mirror; return None if every attempt fails."""
    for url in DATA_SOURCES:
        try:
            log.info("Downloading dataset from %s", url)
            payload = _download(url)
            log.info("Downloaded %.1f MB", len(payload) / 1024 / 1024)

            if url.endswith(".xlsx"):
                df = pd.read_excel(io.BytesIO(payload), engine="openpyxl")
            elif url.endswith(".zip"):
                import zipfile
                with zipfile.ZipFile(io.BytesIO(payload)) as zf:
                    member = next(n for n in zf.namelist() if n.lower().endswith(".xlsx"))
                    with zf.open(member) as f:
                        df = pd.read_excel(f, engine="openpyxl")
            else:
                df = pd.read_csv(io.BytesIO(payload))

            log.info("Loaded %s rows from UCI", f"{len(df):,}")
            return df

        except (urllib.error.URLError, urllib.error.HTTPError, TimeoutError, OSError) as e:
            log.warning("  -> failed (%s): %s", type(e).__name__, e)
        except Exception as e:  # noqa: BLE001
            log.warning("  -> parse error: %s", e)

    return None


def generate_synthetic_data(n_rows: int = 20_000, seed: int = 42) -> pd.DataFrame:
    """
    Produce a deterministic dataset whose schema matches UCI Online Retail
    exactly. Used as a fallback when the real download is unavailable so
    the script is always runnable end-to-end.
    """
    log.info("Generating %s synthetic transactions (seed=%d)", f"{n_rows:,}", seed)
    rng = random.Random(seed)

    products = [
        ("85123A", "WHITE HANGING HEART T-LIGHT HOLDER", 2.55),
        ("71053",  "WHITE METAL LANTERN",               3.39),
        ("84406B", "CREAM CUPID HEARTS COAT HANGER",    2.75),
        ("84029G", "KNITTED UNION FLAG HOT WATER BOTTLE", 3.39),
        ("84029E", "RED WOOLLY HOTTIE WHITE HEART.",    3.39),
        ("22752",  "SET 7 BABUSHKA NESTING BOXES",      7.65),
        ("21730",  "GLASS STAR FROSTED T-LIGHT HOLDER", 4.25),
        ("22633",  "HAND WARMER UNION JACK",            1.85),
        ("22423",  "REGENCY CAKESTAND 3 TIER",         12.75),
        ("22720",  "SET OF 3 CAKE TINS PANTRY DESIGN", 4.95),
        ("47566",  "PARTY BUNTING",                     4.95),
        ("84879",  "ASSORTED COLOUR BIRD ORNAMENT",     1.69),
        ("22086",  "PAPER CHAIN KIT 50'S CHRISTMAS ",   2.95),
        ("21212",  "PACK OF 72 RETROSPOT CAKE CASES",   0.55),
        ("21977",  "PACK OF 60 PINK PAISLEY CAKE CASES", 0.55),
        ("22197",  "POPCORN HOLDER",                    0.85),
        ("23084",  "RABBIT NIGHT LIGHT",                2.08),
        ("85099B", "JUMBO BAG RED RETROSPOT",           1.95),
        ("23203",  "JUMBO BAG DOILEY PATTERNS",         2.08),
        ("20725",  "LUNCH BAG RED RETROSPOT",           1.65),
    ]
    countries = [
        ("United Kingdom", 0.91),
        ("Germany",        0.02),
        ("France",         0.02),
        ("Spain",          0.01),
        ("Netherlands",    0.01),
        ("Belgium",        0.01),
        ("EIRE",           0.01),
        ("Australia",      0.01),
    ]
    country_names = [c for c, _ in countries]
    country_weights = [w for _, w in countries]
    n_customers = 4_000
    customer_ids = [12000 + i for i in range(n_customers)]

    start = datetime(2010, 12, 1, 8, 26)
    span_days = 373  # ~ length of the real dataset's window

    rows = []
    invoice_counter = 536365
    for _ in range(n_rows):
        # ~12 line items per invoice
        if rng.random() < 1 / 12:
            invoice_counter += 1
        stock, desc, base_price = rng.choice(products)
        qty = rng.choices([1, 2, 3, 4, 6, 8, 12, 24, 48], weights=[40,18,10,6,8,6,6,4,2])[0]
        # ~1.5% missing CustomerID (mirrors the real dataset's gap)
        customer = "" if rng.random() < 0.015 else rng.choice(customer_ids)
        # ~1% cancellations (negative qty + 'C' prefix), to exercise cleaning
        if rng.random() < 0.01:
            invoice = f"C{invoice_counter}"
            qty = -qty
        else:
            invoice = str(invoice_counter)
        # ~0.3% price anomalies, to exercise validation
        price = round(base_price * rng.uniform(0.9, 1.1), 2) if rng.random() > 0.003 else 0.0
        ts = start + timedelta(
            days=rng.uniform(0, span_days),
            seconds=rng.randint(0, 12 * 3600),
        )
        country = rng.choices(country_names, weights=country_weights)[0]

        rows.append({
            "InvoiceNo":   invoice,
            "StockCode":   stock,
            "Description": desc,
            "Quantity":    qty,
            "InvoiceDate": ts,
            "UnitPrice":   price,
            "CustomerID":  customer,
            "Country":     country,
        })

    return pd.DataFrame(rows, columns=REQUIRED_COLUMNS)


def extract(offline: bool, limit: Optional[int]) -> pd.DataFrame:
    """Top-level extract step."""
    df = None if offline else extract_from_uci()
    if df is None:
        if not offline:
            log.warning("UCI download unavailable; falling back to synthetic data.")
        df = generate_synthetic_data()

    # Validate schema before going further.
    missing = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(f"Dataset is missing required columns: {missing}")

    if limit is not None and len(df) > limit:
        log.info("Truncating to first %s rows for this run.", f"{limit:,}")
        df = df.head(limit).copy()

    log.info("Extract complete: %s raw rows.", f"{len(df):,}")
    return df


# ---------------------------------------------------------------------------
# 2. TRANSFORM
# ---------------------------------------------------------------------------

# Keyword -> category, evaluated in order. First hit wins.
CATEGORY_RULES = [
    ("BAG",                                "Bags"),
    (("CAKE", "BAKING", "TIN", "OVEN"),    "Kitchen & Baking"),
    (("CANDLE", "T-LIGHT", "TEALIGHT"),    "Candles & Holders"),
    (("LIGHT", "LANTERN", "LAMP"),         "Lighting"),
    (("BOTTLE", "HOTTIE"),                 "Bottles & Warmers"),
    (("BUNTING", "DECORATION", "GARLAND"), "Decorations"),
    (("CHRISTMAS", "ADVENT", "STOCKING"),  "Christmas"),
    (("BOX", "STORAGE", "JAR"),            "Storage"),
    (("HEART", "VALENTINE", "LOVE"),       "Romance & Gifts"),
    (("BIRD", "RABBIT", "BUTTERFLY"),      "Animals"),
    (("CARD", "WRAP", "RIBBON"),           "Stationery & Wrap"),
    (("MUG", "CUP", "GLASS", "PLATE"),     "Tableware"),
]

def categorize(description: str) -> str:
    upper = description.upper()
    for needles, label in CATEGORY_RULES:
        if isinstance(needles, str):
            needles = (needles,)
        if any(n in upper for n in needles):
            return label
    return "Other"


def clean(df: pd.DataFrame) -> pd.DataFrame:
    """Apply the data-quality rules required by the star schema."""
    log.info("Cleaning %s rows...", f"{len(df):,}")
    original = len(df)
    rejected: dict[str, int] = {}

    def drop(mask: pd.Series, reason: str) -> pd.DataFrame:
        n = int(mask.sum())
        if n:
            rejected[reason] = n
        return df.loc[~mask].copy()

    # 1. Normalise text columns.
    for col in ("InvoiceNo", "StockCode", "Description", "Country"):
        df[col] = df[col].astype(str).str.strip()

    # 2. Drop rows missing values in any required column.
    df = drop(df["CustomerID"].isna() | (df["CustomerID"].astype(str).str.strip() == ""),
              "missing_customer_id")
    df = drop(df["Description"].isna() | (df["Description"] == "") | (df["Description"] == "nan"),
              "missing_description")

    # 3. Cast / coerce types.
    df["InvoiceDate"] = pd.to_datetime(df["InvoiceDate"], errors="coerce")
    df["Quantity"]    = pd.to_numeric(df["Quantity"],    errors="coerce")
    df["UnitPrice"]   = pd.to_numeric(df["UnitPrice"],   errors="coerce")
    df["CustomerID"]  = pd.to_numeric(df["CustomerID"],  errors="coerce")
    df = drop(df["InvoiceDate"].isna() | df["Quantity"].isna() |
              df["UnitPrice"].isna()   | df["CustomerID"].isna(),
              "uncoercible_types")
    df["CustomerID"] = df["CustomerID"].astype(int)
    df["Quantity"]   = df["Quantity"].astype(int)

    # 4. Drop cancellations (invoice number starts with 'C').
    df = drop(df["InvoiceNo"].str.upper().str.startswith("C"), "cancellation")

    # 5. Drop non-positive quantities and prices (returns, manual adjustments).
    df = drop(df["Quantity"]  <= 0, "non_positive_quantity")
    df = drop(df["UnitPrice"] <= 0, "non_positive_price")

    # 6. Drop exact duplicates.
    before = len(df)
    df = df.drop_duplicates()
    if len(df) < before:
        rejected["duplicate_row"] = before - len(df)

    # 7. Compute the measure.
    df["TotalAmount"] = (df["Quantity"] * df["UnitPrice"]).round(2)

    log.info("  retained %s / %s rows (%.1f%%)",
             f"{len(df):,}", f"{original:,}", 100 * len(df) / max(original, 1))
    for reason, n in sorted(rejected.items(), key=lambda x: -x[1]):
        log.info("    rejected %-25s %s", reason, f"{n:,}")

    if df.empty:
        raise ValueError("All rows were rejected during cleaning - aborting.")
    return df.reset_index(drop=True)


def build_dimensions(df: pd.DataFrame) -> Tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Build dim_product, dim_customer, dim_date with surrogate keys."""
    log.info("Building dimension tables...")

    # ----- dim_product --------------------------------------------------
    # Pick the most common description per stock code (some products
    # have multiple spellings in the source data).
    desc_per_stock = (
        df.groupby("StockCode")["Description"]
          .agg(lambda s: s.mode().iat[0])
          .reset_index()
    )
    desc_per_stock["category"] = desc_per_stock["Description"].apply(categorize)
    desc_per_stock = desc_per_stock.sort_values("StockCode").reset_index(drop=True)
    desc_per_stock.insert(0, "product_key", desc_per_stock.index + 1)
    dim_product = desc_per_stock.rename(columns={
        "StockCode":   "stock_code",
        "Description": "description",
    })

    # ----- dim_customer -------------------------------------------------
    # One country per customer (most common observed).
    country_per_cust = (
        df.groupby("CustomerID")["Country"]
          .agg(lambda s: s.mode().iat[0])
          .reset_index()
          .sort_values("CustomerID")
          .reset_index(drop=True)
    )
    country_per_cust.insert(0, "customer_key", country_per_cust.index + 1)
    dim_customer = country_per_cust.rename(columns={
        "CustomerID": "customer_id",
        "Country":    "country",
    })

    # ----- dim_date -----------------------------------------------------
    unique_dates = pd.Series(df["InvoiceDate"].dt.normalize().unique()).sort_values()
    dim_date = pd.DataFrame({"full_date": unique_dates}).reset_index(drop=True)
    dim_date["date_key"]    = dim_date["full_date"].dt.strftime("%Y%m%d").astype(int)
    dim_date["day"]         = dim_date["full_date"].dt.day
    dim_date["month"]       = dim_date["full_date"].dt.month
    dim_date["month_name"]  = dim_date["full_date"].dt.strftime("%B")
    dim_date["quarter"]     = dim_date["full_date"].dt.quarter
    dim_date["year"]        = dim_date["full_date"].dt.year
    dim_date["day_of_week"] = dim_date["full_date"].dt.dayofweek + 1   # 1 = Mon
    dim_date["day_name"]    = dim_date["full_date"].dt.strftime("%A")
    dim_date["full_date"]   = dim_date["full_date"].dt.strftime("%Y-%m-%d")
    dim_date = dim_date[[
        "date_key", "full_date", "day", "month", "month_name",
        "quarter", "year", "day_of_week", "day_name",
    ]]

    log.info("  dim_product : %s rows", f"{len(dim_product):,}")
    log.info("  dim_customer: %s rows", f"{len(dim_customer):,}")
    log.info("  dim_date    : %s rows", f"{len(dim_date):,}")
    return dim_product, dim_customer, dim_date


def build_fact(df: pd.DataFrame,
               dim_product:  pd.DataFrame,
               dim_customer: pd.DataFrame,
               dim_date:     pd.DataFrame) -> pd.DataFrame:
    """Resolve natural keys to surrogate keys to produce fact_sales."""
    log.info("Building fact_sales...")

    prod_lookup = dict(zip(dim_product["stock_code"],   dim_product["product_key"]))
    cust_lookup = dict(zip(dim_customer["customer_id"], dim_customer["customer_key"]))

    fact = pd.DataFrame({
        "invoice_no":   df["InvoiceNo"].values,
        "product_key":  df["StockCode"].map(prod_lookup).values,
        "customer_key": df["CustomerID"].map(cust_lookup).values,
        "date_key":     df["InvoiceDate"].dt.strftime("%Y%m%d").astype(int).values,
        "quantity":     df["Quantity"].values,
        "unit_price":   df["UnitPrice"].values,
        "total_amount": df["TotalAmount"].values,
    })

    # Referential integrity check before insert.
    if fact["product_key"].isna().any() or fact["customer_key"].isna().any():
        bad = int(fact["product_key"].isna().sum() + fact["customer_key"].isna().sum())
        raise AssertionError(f"Fact has {bad} unresolved foreign keys")

    valid_dates = set(dim_date["date_key"])
    if not set(fact["date_key"]).issubset(valid_dates):
        raise AssertionError("Fact references dates missing from dim_date")

    fact.insert(0, "sale_key", range(1, len(fact) + 1))
    log.info("  fact_sales  : %s rows", f"{len(fact):,}")
    return fact


# ---------------------------------------------------------------------------
# 3. LOAD  (DDL + INSERT)
# ---------------------------------------------------------------------------

DDL = """
DROP TABLE IF EXISTS fact_sales;
DROP TABLE IF EXISTS dim_product;
DROP TABLE IF EXISTS dim_customer;
DROP TABLE IF EXISTS dim_date;

CREATE TABLE dim_product (
    product_key   INTEGER PRIMARY KEY,
    stock_code    TEXT    NOT NULL UNIQUE,
    description   TEXT    NOT NULL,
    category      TEXT    NOT NULL
);

CREATE TABLE dim_customer (
    customer_key  INTEGER PRIMARY KEY,
    customer_id   INTEGER NOT NULL UNIQUE,
    country       TEXT    NOT NULL
);

CREATE TABLE dim_date (
    date_key     INTEGER PRIMARY KEY,    -- YYYYMMDD
    full_date    TEXT    NOT NULL,
    day          INTEGER NOT NULL,
    month        INTEGER NOT NULL,
    month_name   TEXT    NOT NULL,
    quarter      INTEGER NOT NULL,
    year         INTEGER NOT NULL,
    day_of_week  INTEGER NOT NULL,       -- 1 = Monday
    day_name     TEXT    NOT NULL
);

CREATE TABLE fact_sales (
    sale_key      INTEGER PRIMARY KEY,
    invoice_no    TEXT    NOT NULL,
    product_key   INTEGER NOT NULL REFERENCES dim_product(product_key),
    customer_key  INTEGER NOT NULL REFERENCES dim_customer(customer_key),
    date_key      INTEGER NOT NULL REFERENCES dim_date(date_key),
    quantity      INTEGER NOT NULL CHECK (quantity > 0),
    unit_price    REAL    NOT NULL CHECK (unit_price > 0),
    total_amount  REAL    NOT NULL CHECK (total_amount > 0)
);

CREATE INDEX idx_fact_product  ON fact_sales(product_key);
CREATE INDEX idx_fact_customer ON fact_sales(customer_key);
CREATE INDEX idx_fact_date     ON fact_sales(date_key);
"""

def create_schema(conn: sqlite3.Connection) -> None:
    log.info("Creating star schema...")
    conn.executescript(DDL)
    conn.commit()


def load(conn: sqlite3.Connection,
         dim_product: pd.DataFrame,
         dim_customer: pd.DataFrame,
         dim_date: pd.DataFrame,
         fact_sales: pd.DataFrame) -> None:
    log.info("Loading tables...")
    dim_product .to_sql("dim_product",  conn, if_exists="append", index=False)
    dim_customer.to_sql("dim_customer", conn, if_exists="append", index=False)
    dim_date    .to_sql("dim_date",     conn, if_exists="append", index=False)
    fact_sales  .to_sql("fact_sales",   conn, if_exists="append", index=False)
    conn.commit()

    # Post-load validation: row counts must match the staged dataframes.
    for table, expected in (
        ("dim_product",  len(dim_product)),
        ("dim_customer", len(dim_customer)),
        ("dim_date",     len(dim_date)),
        ("fact_sales",   len(fact_sales)),
    ):
        (actual,) = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()
        if actual != expected:
            raise AssertionError(f"{table}: expected {expected:,}, loaded {actual:,}")
        log.info("  %-13s %s rows OK", table, f"{actual:,}")


# ---------------------------------------------------------------------------
# 4. ANALYTICAL QUERY
# ---------------------------------------------------------------------------

ANALYTICAL_QUERY = """
-- Total sales by product category per month (top 25 results)
SELECT
    d.year                                AS year,
    d.month_name                          AS month,
    p.category                            AS category,
    COUNT(DISTINCT f.invoice_no)          AS orders,
    SUM(f.quantity)                       AS units_sold,
    ROUND(SUM(f.total_amount), 2)         AS revenue
FROM   fact_sales   AS f
JOIN   dim_product  AS p ON p.product_key  = f.product_key
JOIN   dim_date     AS d ON d.date_key     = f.date_key
JOIN   dim_customer AS c ON c.customer_key = f.customer_key
GROUP BY d.year, d.month, p.category
ORDER BY revenue DESC
LIMIT 25;
"""

TOP_COUNTRIES_QUERY = """
-- Top 5 countries by revenue (demonstrates dim_customer join)
SELECT
    c.country,
    COUNT(DISTINCT c.customer_key)        AS customers,
    ROUND(SUM(f.total_amount), 2)         AS revenue
FROM   fact_sales   f
JOIN   dim_customer c ON c.customer_key = f.customer_key
GROUP BY c.country
ORDER BY revenue DESC
LIMIT 5;
"""

def analyze(conn: sqlite3.Connection) -> None:
    log.info("Running analytical query...")
    print()
    print("=" * 78)
    print("ANALYTICAL QUERY  --  Total sales by product category per month (top 25)")
    print("=" * 78)
    result = pd.read_sql_query(ANALYTICAL_QUERY, conn)
    if result.empty:
        print("(no rows)")
    else:
        print(result.to_string(index=False))

    print()
    print("=" * 78)
    print("BONUS QUERY       --  Top 5 countries by revenue")
    print("=" * 78)
    print(pd.read_sql_query(TOP_COUNTRIES_QUERY, conn).to_string(index=False))
    print()


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def parse_args(argv: Optional[list] = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[1])
    p.add_argument("--db", default=":memory:",
                   help="SQLite database path (default: in-memory).")
    p.add_argument("--offline", action="store_true",
                   help="Skip the download and use the synthetic generator.")
    p.add_argument("--limit", type=int, default=None,
                   help="Cap the number of source rows (useful for testing).")
    return p.parse_args(argv)


def main(argv: Optional[list] = None) -> int:
    args = parse_args(argv)

    log.info("=" * 70)
    log.info("E-commerce Star Schema ETL Pipeline")
    log.info("=" * 70)

    # 1. Extract
    raw = extract(offline=args.offline, limit=args.limit)

    # 2. Transform
    clean_df = clean(raw)
    dim_product, dim_customer, dim_date = build_dimensions(clean_df)
    fact_sales = build_fact(clean_df, dim_product, dim_customer, dim_date)

    # 3. Load
    conn = sqlite3.connect(args.db)
    try:
        conn.execute("PRAGMA foreign_keys = ON")
        create_schema(conn)
        load(conn, dim_product, dim_customer, dim_date, fact_sales)

        # 4. Analyze
        analyze(conn)
    finally:
        conn.close()

    log.info("Pipeline finished successfully.")
    return 0


if __name__ == "__main__":
    sys.exit(main())

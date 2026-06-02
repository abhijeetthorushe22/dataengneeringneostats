"""
================================================================================
 ABC Retail Solutions — End-to-End Data Engineering Pipeline
================================================================================
 Author      : Data Engineering Team
 Environment : Azure Databricks (PySpark) / Local Python
 Storage     : Azure Data Lake Storage Gen2 (ADLS Gen2)
 Date        : June 2025

 Description :
   This script implements a complete data engineering pipeline for ABC Retail
   Solutions. It ingests retail transaction data from two source systems stored
   in ADLS Gen2, applies transformations and cleaning, computes business KPIs,
   and writes curated output back to ADLS Gen2 for Power BI consumption.

 Pipeline Stages:
   1. Data Ingestion       — Read Excel sheets from ADLS Gen2 /raw/ container
   2. Union                — Combine retail_data1 and retail_data2
   3. Deduplication        — Keep successful transactions, drop duplicates
   4. Date Standardization — Parse all date formats → yyyy-MM-dd
   5. Enrichment           — Join with product_details for category/price fix
   6. Standardization      — Normalize text fields (category, city, etc.)
   7. Quantity Validation  — Remove rows with quantity <= 0
   8. PII Masking          — SHA-256 hash email and phone columns
   9. Feature Engineering  — Compute net_price, revenue, year_month
  10. KPI Aggregation      — Revenue by category, city, month, channel, product
  11. Output               — Write curated CSVs to ADLS Gen2 /curated/ container
  12. Validation           — Final pipeline quality checks

 Deliverables:
   - curated_retail_data.csv
   - kpi_revenue_by_category.csv
   - kpi_revenue_by_city.csv
   - kpi_monthly_revenue.csv
   - kpi_revenue_by_payment_method.csv
   - kpi_revenue_by_channel.csv
   - kpi_top_products.csv
   - kpi_revenue_city_category.csv
================================================================================
"""

# ──────────────────────────────────────────────────────────────────────────────
# IMPORTS
# ──────────────────────────────────────────────────────────────────────────────
import logging
import hashlib
import os
import sys
from datetime import datetime

import pandas as pd
import numpy as np


# ──────────────────────────────────────────────────────────────────────────────
# LOGGING CONFIGURATION
# ──────────────────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S',
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler('pipeline.log', mode='w')
    ]
)
logger = logging.getLogger('RetailPipeline')


# ──────────────────────────────────────────────────────────────────────────────
# MODE SELECTION
# LOCAL_MODE = True  → runs on your local machine (no Azure needed)
# LOCAL_MODE = True  # Local mode: reads Excel from local Data folder via SAS URL
# ──────────────────────────────────────────────────────────────────────────────
LOCAL_MODE = True  # Local mode: reads Excel from local Data folder

# ──────────────────────────────────────────────────────────────────────────────
# AZURE BLOB STORAGE CONFIGURATION
# SAS type: Blob-level, Read-only (sp=r, sr=b)
# Note: Blob-level SAS cannot mount containers (needs sr=c for that).
#       Pipeline reads Excel directly via SAS URL; output is written locally.
# ──────────────────────────────────────────────────────────────────────────────
STORAGE_ACCOUNT_NAME = "abhijeettt"
CONTAINER_RAW        = "newdocument"      # container where Excel was uploaded
CONTAINER_CURATED    = "curated"          # for future use with container SAS
SAS_TOKEN            = "<your-sas-token>"           # Generate from Azure Portal → Storage → Shared access signature

# Direct blob SAS URL — pandas reads Excel straight from Azure (no Databricks needed)
# Generate a fresh SAS URL from Azure Portal → Storage Account → Containers → newdocument → your file → Generate SAS
AZURE_BLOB_SAS_URL = (
    "https://abhijeettt.blob.core.windows.net/newdocument/"
    "USECASE%20-%20Data%20Engineering.xlsx?"
    "<paste-your-fresh-sas-token-here>"
)

MOUNT_POINT_RAW      = "/mnt/raw"         # Databricks DBFS (future use)
MOUNT_POINT_CURATED  = "/mnt/curated"     # Databricks DBFS (future use)

# ── File paths — auto-selected based on mode ──────────────────────────────────
_SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
if LOCAL_MODE:
    EXCEL_FILE_PATH = os.path.normpath(os.path.join(_SCRIPT_DIR, '..', 'Data', 'USECASE - Data Engineering.xlsx'))
    CURATED_PATH    = os.path.normpath(os.path.join(_SCRIPT_DIR, '..', 'Data'))
else:
    # Azure mode: read directly from blob SAS URL; write CSVs locally
    EXCEL_FILE_PATH = AZURE_BLOB_SAS_URL
    CURATED_PATH    = os.path.normpath(os.path.join(_SCRIPT_DIR, '..', 'Data'))

# Expected column schemas
EXPECTED_TRANSACTION_COLS = [
    'transaction_id', 'customer_id', 'customer_name', 'product_id',
    'price', 'product_name', 'category', 'purchase_location', 'city',
    'transaction_date', 'quantity', 'payment_method', 'discount',
    'email', 'phone', 'payment_status'
]
EXPECTED_PRODUCT_COLS = ['product_id', 'product_name', 'category', 'price']


# ──────────────────────────────────────────────────────────────────────────────
# UTILITY FUNCTIONS
# ──────────────────────────────────────────────────────────────────────────────

def mount_adls(storage_account: str, container: str, sas_token: str, mount_point: str) -> None:
    """
    Mount an ADLS Gen2 container to Databricks FileSystem (DBFS).

    Args:
        storage_account : Azure storage account name
        container       : Blob container name (e.g. 'raw', 'curated')
        sas_token       : SAS token for authentication
        mount_point     : DBFS mount point path (e.g. '/mnt/raw')
    """
    try:
        existing_mounts = [m.mountPoint for m in dbutils.fs.mounts()]
        if mount_point in existing_mounts:
            logger.info(f"Already mounted: {mount_point}")
            return

        source_url = f"wasbs://{container}@{storage_account}.blob.core.windows.net"
        conf_key   = f"fs.azure.sas.{container}.{storage_account}.blob.core.windows.net"

        dbutils.fs.mount(
            source=source_url,
            mount_point=mount_point,
            extra_configs={conf_key: sas_token}
        )
        logger.info(f"Successfully mounted {container} → {mount_point}")
    except Exception as e:
        logger.error(f"Mount failed for {mount_point}: {e}")
        raise


def validate_schema(df: pd.DataFrame, expected_cols: list, sheet_name: str) -> pd.DataFrame:
    """
    Validate DataFrame schema against expected columns.

    Args:
        df            : Input DataFrame
        expected_cols : List of expected column names
        sheet_name    : Name of the sheet (for logging)

    Returns:
        The original DataFrame (unchanged)
    """
    missing = set(expected_cols) - set(df.columns)
    extra   = set(df.columns) - set(expected_cols)
    if missing:
        logger.warning(f"[{sheet_name}] Missing columns: {missing}")
    if extra:
        logger.warning(f"[{sheet_name}] Extra columns (will be retained): {extra}")
    if not missing:
        logger.info(f"[{sheet_name}] Schema validated ✓  ({len(df):,} rows)")
    return df


def parse_date_flexible(val) -> datetime | None:
    """
    Parse various date formats into a Python date object.

    Supports:
      - Python datetime objects (from openpyxl/Excel)
      - String formats: MM-DD-YYYY, YYYY-MM-DD, DD-MM-YYYY, MM/DD/YYYY
      - pandas Timestamp objects

    Args:
        val : Raw date value from DataFrame

    Returns:
        datetime.date object or None if unparseable
    """
    if pd.isnull(val):
        return pd.NaT
    if isinstance(val, datetime):
        return val.date()
    if isinstance(val, str):
        val = val.strip()
        for fmt in ('%m-%d-%Y', '%Y-%m-%d', '%d-%m-%Y', '%m/%d/%Y', '%d/%m/%Y'):
            try:
                return datetime.strptime(val, fmt).date()
            except ValueError:
                continue
    try:
        return pd.to_datetime(val).date()
    except Exception:
        return pd.NaT


def sha256_mask(value) -> str | None:
    """
    Apply SHA-256 hash to a value for PII masking.

    Args:
        value : Raw PII value (email or phone number)

    Returns:
        64-character hexadecimal SHA-256 digest, or None if value is null
    """
    if pd.isnull(value):
        return None
    return hashlib.sha256(str(value).strip().lower().encode('utf-8')).hexdigest()


def save_to_adls(df: pd.DataFrame, filename: str, path: str = CURATED_PATH) -> None:
    """
    Save a DataFrame as a CSV file.
    In LOCAL_MODE: writes to Data/ folder.
    In Azure mode: writes to ADLS Gen2 curated container via DBFS.

    Args:
        df       : DataFrame to save
        filename : Target filename (e.g. 'curated_retail_data.csv')
        path     : Base directory path
    """
    os.makedirs(path, exist_ok=True)   # safe no-op if directory already exists
    full_path = os.path.join(path, filename)
    df.to_csv(full_path, index=False)
    logger.info(f"  ✓ Saved '{filename}' → {len(df):,} rows, {len(df.columns)} columns")


# ──────────────────────────────────────────────────────────────────────────────
# PHASE 1: AZURE SETUP — MOUNT ADLS GEN2
# ──────────────────────────────────────────────────────────────────────────────
def setup_azure_mounts():
    """Mount raw and curated ADLS Gen2 containers to DBFS."""
    logger.info("=" * 60)
    logger.info("PHASE 1: Azure ADLS Gen2 Mount Setup")
    logger.info("=" * 60)
    mount_adls(STORAGE_ACCOUNT_NAME, CONTAINER_RAW,     SAS_TOKEN, MOUNT_POINT_RAW)
    mount_adls(STORAGE_ACCOUNT_NAME, CONTAINER_CURATED, SAS_TOKEN, MOUNT_POINT_CURATED)
    logger.info("Azure mounts ready.")


# ──────────────────────────────────────────────────────────────────────────────
# PHASE 2: DATA INGESTION
# ──────────────────────────────────────────────────────────────────────────────
def ingest_data(excel_path: str) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """
    Read all three sheets from the source Excel file.

    Sheets:
      - product_details : Dimension/reference table (10 records)
      - retail_data1    : Transactions from Source System 1 (~4,243 records)
      - retail_data2    : Transactions from Source System 2 (~4,251 records)

    Args:
        excel_path : Path to the Excel file (DBFS path)

    Returns:
        Tuple of (df_product, df_retail1, df_retail2)
    """
    logger.info("=" * 60)
    logger.info("PHASE 2: Data Ingestion")
    logger.info("=" * 60)
    logger.info(f"Reading from: {excel_path}")

    df_product = pd.read_excel(excel_path, sheet_name='product_details')
    df_retail1 = pd.read_excel(excel_path, sheet_name='retail_data1')
    df_retail2 = pd.read_excel(excel_path, sheet_name='retail_data2')

    # Validate schemas
    validate_schema(df_product, EXPECTED_PRODUCT_COLS,     'product_details')
    validate_schema(df_retail1, EXPECTED_TRANSACTION_COLS, 'retail_data1')
    validate_schema(df_retail2, EXPECTED_TRANSACTION_COLS, 'retail_data2')

    logger.info(f"Ingestion complete → product_details: {len(df_product)} | retail_data1: {len(df_retail1):,} | retail_data2: {len(df_retail2):,}")
    return df_product, df_retail1, df_retail2


# ──────────────────────────────────────────────────────────────────────────────
# PHASE 3: UNION SOURCE DATASETS
# ──────────────────────────────────────────────────────────────────────────────
def union_datasets(df_retail1: pd.DataFrame, df_retail2: pd.DataFrame) -> pd.DataFrame:
    """
    Combine retail_data1 and retail_data2 into a single unified DataFrame.
    Adds a 'source_system' column for traceability.

    Args:
        df_retail1 : Transactions from Source System 1
        df_retail2 : Transactions from Source System 2

    Returns:
        Combined DataFrame with source_system column
    """
    logger.info("=" * 60)
    logger.info("PHASE 3: Union Source Datasets")
    logger.info("=" * 60)

    df_retail1 = df_retail1.copy()
    df_retail2 = df_retail2.copy()
    df_retail1['source_system'] = 'system_1'
    df_retail2['source_system'] = 'system_2'

    df_raw = pd.concat([df_retail1, df_retail2], ignore_index=True)
    logger.info(f"Union complete → Total rows: {len(df_raw):,}")

    # Initial null analysis
    null_summary = df_raw.isnull().sum()
    null_summary = null_summary[null_summary > 0]
    if not null_summary.empty:
        logger.info(f"Initial null counts:\n{null_summary.to_string()}")

    return df_raw


# ──────────────────────────────────────────────────────────────────────────────
# PHASE 4: DATA TRANSFORMATION & CLEANING
# ──────────────────────────────────────────────────────────────────────────────
def clean_data(df_raw: pd.DataFrame, df_product: pd.DataFrame) -> pd.DataFrame:
    """
    Apply all data cleaning and transformation steps.

    Transformations:
      4.1 Deduplication         — Keep successful transaction for duplicate IDs
      4.2 Date standardization  — Parse all formats → yyyy-MM-dd
      4.3 Enrichment            — Join with product_details for category/price
      4.4 Text standardization  — Normalize city, payment_method, etc.
      4.5 Quantity validation   — Remove rows where quantity <= 0
      4.6 PII masking           — SHA-256 hash email and phone

    Args:
        df_raw     : Combined raw transaction DataFrame
        df_product : Product dimension/reference table

    Returns:
        Cleaned and transformed DataFrame
    """
    logger.info("=" * 60)
    logger.info("PHASE 4: Data Transformation & Cleaning")
    logger.info("=" * 60)

    before_total = len(df_raw)
    df = df_raw.copy()

    # ── 4.1 DEDUPLICATION ──────────────────────────────────────────────────
    # Strategy: For duplicate transaction_id, prefer 'successful' payment_status.
    # Sort by status priority so 'successful' rows appear first.
    STATUS_ORDER = {'successful': 0, 'failed': 1, 'pending': 2}
    df['status_rank'] = df['payment_status'].str.lower().map(STATUS_ORDER).fillna(99)
    df = df.sort_values(['transaction_id', 'status_rank'])
    df = df.drop_duplicates(subset='transaction_id', keep='first').copy()
    df.drop(columns=['status_rank'], inplace=True)
    logger.info(f"  [4.1 Dedup]     {before_total:,} → {len(df):,} rows  (removed {before_total - len(df):,} duplicates)")

    # ── 4.2 DATE STANDARDIZATION ───────────────────────────────────────────
    df['transaction_date'] = df['transaction_date'].apply(parse_date_flexible)
    df['transaction_date'] = pd.to_datetime(df['transaction_date'])
    invalid_dates = df['transaction_date'].isnull().sum()
    if invalid_dates:
        logger.warning(f"  [4.2 Dates]     {invalid_dates} rows have unparseable dates (will be dropped later)")
    logger.info(f"  [4.2 Dates]     Date range: {df['transaction_date'].min()} → {df['transaction_date'].max()}")

    # ── 4.3 ENRICHMENT VIA product_details JOIN ────────────────────────────
    # Use product_id as the reliable join key to fix category aliases and
    # product name inconsistencies, and impute missing prices.
    df_ref = df_product[['product_id', 'product_name', 'category', 'price']].copy()
    df_ref.columns = ['product_id', 'std_product_name', 'std_category', 'std_price']

    df = df.merge(df_ref, on='product_id', how='left')
    df['category']     = df['std_category'].fillna(df['category'].str.title())
    df['product_name'] = df['std_product_name'].fillna(df['product_name'].str.title())

    missing_prices_before = df['price'].isnull().sum()
    df['price'] = df['price'].fillna(df['std_price'])
    missing_prices_after = df['price'].isnull().sum()
    df.drop(columns=['std_product_name', 'std_category', 'std_price'], inplace=True)

    logger.info(f"  [4.3 Enrich]    Categories and product names normalized via product_id join")
    logger.info(f"  [4.3 Enrich]    Imputed {missing_prices_before - missing_prices_after} missing prices")

    # ── 4.4 TEXT STANDARDIZATION ───────────────────────────────────────────
    df['purchase_location'] = df['purchase_location'].str.lower().str.strip()
    df['payment_method']    = df['payment_method'].str.strip().str.title()
    df['payment_status']    = df['payment_status'].str.lower().str.strip()
    df['city']              = df['city'].str.strip().str.title()
    logger.info(f"  [4.4 Std]       Normalized: purchase_location, payment_method, payment_status, city")

    # ── 4.5 QUANTITY VALIDATION ────────────────────────────────────────────
    before_qty = len(df)
    df['quantity'] = pd.to_numeric(df['quantity'], errors='coerce')
    df = df[df['quantity'] > 0]
    logger.info(f"  [4.5 Qty]       Removed {before_qty - len(df):,} rows with invalid quantity (<=0 or null)")

    # ── 4.6 PII MASKING ───────────────────────────────────────────────────
    df['email'] = df['email'].apply(sha256_mask)
    df['phone'] = df['phone'].apply(sha256_mask)
    logger.info(f"  [4.6 PII]       email and phone masked with SHA-256 hash")

    # ── FINAL NULL DROP ────────────────────────────────────────────────────
    critical_cols = ['transaction_id', 'product_id', 'price', 'quantity', 'transaction_date']
    before_drop = len(df)
    df.dropna(subset=critical_cols, inplace=True)
    logger.info(f"  [Final Drop]    Removed {before_drop - len(df):,} rows with nulls in critical columns")

    logger.info(f"\n  CLEANING SUMMARY:")
    logger.info(f"    Raw rows (after union)  : {before_total:,}")
    logger.info(f"    Final curated rows      : {len(df):,}")
    logger.info(f"    Total removed           : {before_total - len(df):,}")

    return df


# ──────────────────────────────────────────────────────────────────────────────
# PHASE 5: FEATURE ENGINEERING
# ──────────────────────────────────────────────────────────────────────────────
def engineer_features(df: pd.DataFrame) -> pd.DataFrame:
    """
    Compute derived columns for revenue analysis and time-series reporting.

    New columns:
      - net_price   : price × (1 − discount)
      - revenue     : net_price × quantity
      - year_month  : YYYY-MM period string
      - month_name  : Full month name + year (e.g., 'January 2025')
      - day_of_week : Day name (e.g., 'Monday')

    Args:
        df : Cleaned transaction DataFrame

    Returns:
        DataFrame with additional derived columns
    """
    logger.info("=" * 60)
    logger.info("PHASE 5: Feature Engineering")
    logger.info("=" * 60)

    df = df.copy()
    df['price']    = pd.to_numeric(df['price'],    errors='coerce')
    df['discount'] = pd.to_numeric(df['discount'], errors='coerce').fillna(0)
    df['quantity'] = pd.to_numeric(df['quantity'], errors='coerce')

    df['net_price']   = df['price'] * (1 - df['discount'])
    df['revenue']     = df['net_price'] * df['quantity']
    df['year_month']  = df['transaction_date'].dt.to_period('M').astype(str)
    df['month_name']  = df['transaction_date'].dt.strftime('%B %Y')
    df['day_of_week'] = df['transaction_date'].dt.day_name()

    logger.info(f"  Added: net_price, revenue, year_month, month_name, day_of_week")
    logger.info(f"  Total revenue (all transactions): ₹{df['revenue'].sum():,.0f}")
    return df


# ──────────────────────────────────────────────────────────────────────────────
# PHASE 6: KPI AGGREGATION
# ──────────────────────────────────────────────────────────────────────────────
def compute_kpis(df: pd.DataFrame) -> dict[str, pd.DataFrame]:
    """
    Compute all business KPI aggregations from the curated dataset.

    Only successful transactions are used for KPI calculations.

    KPIs computed:
      1. Total revenue summary (scalar metrics)
      2. Revenue by Category
      3. Revenue by City
      4. Monthly Revenue Trend
      5. Revenue by Payment Method
      6. Revenue by Channel (online vs offline)
      7. Top 10 Products by Revenue
      8. Revenue by City x Category (cross-analysis)

    Args:
        df : Feature-engineered transaction DataFrame

    Returns:
        Dictionary of {kpi_name: DataFrame}
    """
    logger.info("=" * 60)
    logger.info("PHASE 6: KPI Aggregation")
    logger.info("=" * 60)

    df_s = df[df['payment_status'] == 'successful'].copy()
    logger.info(f"  Using {len(df_s):,} successful transactions for KPIs")

    # ── KPI 1: Summary Metrics ──
    total_revenue      = df_s['revenue'].sum()
    total_transactions = df_s['transaction_id'].nunique()
    total_customers    = df_s['customer_id'].nunique()
    avg_order_value    = df_s['revenue'].mean()

    logger.info(f"\n  ╔══════════════════════════════════════════╗")
    logger.info(f"  ║         BUSINESS KPI SUMMARY            ║")
    logger.info(f"  ╠══════════════════════════════════════════╣")
    logger.info(f"  ║ Total Revenue       : ₹{total_revenue:>15,.0f} ║")
    logger.info(f"  ║ Total Transactions  : {total_transactions:>18,} ║")
    logger.info(f"  ║ Unique Customers    : {total_customers:>18,} ║")
    logger.info(f"  ║ Avg Order Value     : ₹{avg_order_value:>15,.0f} ║")
    logger.info(f"  ╚══════════════════════════════════════════╝")

    kpis = {}

    # ── KPI 2: Revenue by Category ──
    kpis['kpi_revenue_by_category'] = (
        df_s.groupby('category')
        .agg(
            total_revenue   = ('revenue',        'sum'),
            total_orders    = ('transaction_id', 'count'),
            avg_order_value = ('revenue',        'mean'),
            total_units     = ('quantity',       'sum')
        )
        .reset_index()
        .sort_values('total_revenue', ascending=False)
        .assign(revenue_share_pct=lambda x: (x['total_revenue'] / x['total_revenue'].sum() * 100).round(2))
    )

    # ── KPI 3: Revenue by City ──
    kpis['kpi_revenue_by_city'] = (
        df_s.groupby('city')
        .agg(
            total_revenue   = ('revenue',        'sum'),
            total_orders    = ('transaction_id', 'count'),
            avg_order_value = ('revenue',        'mean')
        )
        .reset_index()
        .sort_values('total_revenue', ascending=False)
        .assign(revenue_share_pct=lambda x: (x['total_revenue'] / x['total_revenue'].sum() * 100).round(2))
    )

    # ── KPI 4: Monthly Revenue Trend ──
    kpis['kpi_monthly_revenue'] = (
        df_s.groupby('year_month')
        .agg(
            total_revenue = ('revenue',        'sum'),
            total_orders  = ('transaction_id', 'count')
        )
        .reset_index()
        .sort_values('year_month')
    )

    # ── KPI 5: Revenue by Payment Method ──
    kpis['kpi_revenue_by_payment_method'] = (
        df_s.groupby('payment_method')
        .agg(
            total_revenue = ('revenue',        'sum'),
            total_orders  = ('transaction_id', 'count')
        )
        .reset_index()
        .sort_values('total_revenue', ascending=False)
    )

    # ── KPI 6: Revenue by Channel ──
    kpi_channel = (
        df_s.groupby('purchase_location')
        .agg(
            total_revenue = ('revenue',        'sum'),
            total_orders  = ('transaction_id', 'count'),
            total_units   = ('quantity',       'sum')
        )
        .reset_index()
    )
    kpi_channel['revenue_share_pct'] = (kpi_channel['total_revenue'] / kpi_channel['total_revenue'].sum() * 100).round(2)
    kpis['kpi_revenue_by_channel'] = kpi_channel

    # ── KPI 7: Top 10 Products by Revenue ──
    kpis['kpi_top_products'] = (
        df_s.groupby(['product_id', 'product_name'])
        .agg(
            total_revenue = ('revenue',        'sum'),
            total_units   = ('quantity',       'sum'),
            total_orders  = ('transaction_id', 'count')
        )
        .reset_index()
        .sort_values('total_revenue', ascending=False)
        .head(10)
    )

    # ── KPI 8: Revenue by City x Category ──
    kpis['kpi_revenue_city_category'] = (
        df_s.groupby(['city', 'category'])
        .agg(total_revenue=('revenue', 'sum'))
        .reset_index()
        .sort_values('total_revenue', ascending=False)
    )

    for kpi_name, kpi_df in kpis.items():
        logger.info(f"  ✓ {kpi_name}: {len(kpi_df)} rows")

    return kpis


# ──────────────────────────────────────────────────────────────────────────────
# PHASE 7: WRITE TO ADLS GEN2
# ──────────────────────────────────────────────────────────────────────────────
def write_output(df_clean: pd.DataFrame, kpis: dict[str, pd.DataFrame], path: str = CURATED_PATH) -> None:
    """
    Write the curated dataset and all KPI tables to ADLS Gen2.

    Args:
        df_clean : Final cleaned transaction DataFrame
        kpis     : Dictionary of KPI DataFrames {name: DataFrame}
        path     : Base directory path in DBFS
    """
    logger.info("=" * 60)
    logger.info("PHASE 7: Write Output to ADLS Gen2")
    logger.info("=" * 60)

    # Main curated dataset
    save_to_adls(df_clean, "curated_retail_data.csv", path)

    # KPI tables
    for kpi_name, kpi_df in kpis.items():
        save_to_adls(kpi_df, f"{kpi_name}.csv", path)

    logger.info(f"All files written to {path} ✓")


# ──────────────────────────────────────────────────────────────────────────────
# PHASE 8: PIPELINE VALIDATION
# ──────────────────────────────────────────────────────────────────────────────
def validate_pipeline(df_clean: pd.DataFrame, df_product: pd.DataFrame) -> bool:
    """
    Run automated quality checks on the final curated dataset.

    Checks:
      - No null transaction_id
      - No duplicate transaction_id
      - No null prices
      - No null dates
      - All quantities > 0
      - Revenue column present and non-negative
      - Email column is SHA-256 hashed (64 chars)
      - All categories are in the standard reference set
      - Total revenue > 0

    Args:
        df_clean   : Final curated DataFrame
        df_product : Product reference table

    Returns:
        True if all checks pass, False otherwise
    """
    logger.info("=" * 60)
    logger.info("PHASE 8: Pipeline Validation")
    logger.info("=" * 60)

    checks = {
        "No null transaction_id"        : df_clean['transaction_id'].isnull().sum() == 0,
        "No duplicate transaction_id"   : df_clean['transaction_id'].duplicated().sum() == 0,
        "No null prices"                : df_clean['price'].isnull().sum() == 0,
        "No null dates"                 : df_clean['transaction_date'].isnull().sum() == 0,
        "All quantities > 0"            : (df_clean['quantity'] > 0).all(),
        "Revenue column present"        : 'revenue' in df_clean.columns,
        "Revenue is non-negative"       : (df_clean['revenue'] >= 0).all(),
        "Email column is hashed"        : df_clean['email'].dropna().str.len().median() == 64,
        "Category values normalized"    : set(df_clean['category'].dropna().unique()).issubset(
                                              set(df_product['category'].unique())
                                          ),
        "Total revenue > 0"             : df_clean['revenue'].sum() > 0,
    }

    all_passed = True
    for check_name, result in checks.items():
        status = "✅ PASS" if result else "❌ FAIL"
        if not result:
            all_passed = False
        logger.info(f"  {status}  {check_name}")

    logger.info("-" * 60)
    if all_passed:
        logger.info("  ✅ ALL CHECKS PASSED — Pipeline completed successfully!")
    else:
        logger.error("  ❌ Some checks failed — Review the pipeline steps above.")
    logger.info("=" * 60)

    return all_passed


# ──────────────────────────────────────────────────────────────────────────────
# MAIN PIPELINE ORCHESTRATOR
# ──────────────────────────────────────────────────────────────────────────────
def run_pipeline() -> None:
    """
    Orchestrate the complete end-to-end retail data engineering pipeline.

    Execution order:
      1. Azure setup (ADLS Gen2 mounts)
      2. Data ingestion from Excel
      3. Union source datasets
      4. Data cleaning & transformation
      5. Feature engineering
      6. KPI aggregation
      7. Write output to ADLS Gen2
      8. Pipeline validation
    """
    pipeline_start = datetime.now()
    logger.info("╔══════════════════════════════════════════════════════════╗")
    logger.info("║   ABC RETAIL SOLUTIONS — DATA ENGINEERING PIPELINE      ║")
    logger.info("║   Azure Databricks + ADLS Gen2                          ║")
    logger.info(f"║   Started: {pipeline_start.strftime('%Y-%m-%d %H:%M:%S')}                           ║")
    logger.info("╚══════════════════════════════════════════════════════════╝\n")

    try:
        # Phase 1: Azure setup
        if LOCAL_MODE:
            logger.info("=" * 60)
            logger.info("PHASE 1: LOCAL MODE - Skipping Azure mount setup")
            logger.info(f"  Reading from : {EXCEL_FILE_PATH}")
            logger.info(f"  Writing to   : {CURATED_PATH}")
            logger.info("=" * 60)
        else:
            logger.info("=" * 60)
            logger.info("PHASE 1: AZURE MODE - Direct Blob SAS URL access")
            logger.info(f"  Storage Account : {STORAGE_ACCOUNT_NAME}")
            logger.info(f"  Container (raw) : {CONTAINER_RAW}")
            logger.info(f"  Reading Excel   : via Blob SAS URL (blob-level, read-only)")
            logger.info(f"  Writing CSVs    : {CURATED_PATH} (local)")
            logger.info("  NOTE: For full Databricks mount, upgrade to container-level SAS (sr=c)")
            logger.info("=" * 60)

        # Phase 2: Ingestion
        df_product, df_retail1, df_retail2 = ingest_data(EXCEL_FILE_PATH)

        # Phase 3: Union
        df_raw = union_datasets(df_retail1, df_retail2)

        # Phase 4: Clean
        df_clean = clean_data(df_raw, df_product)

        # Phase 5: Features
        df_clean = engineer_features(df_clean)

        # Phase 6: KPIs
        kpis = compute_kpis(df_clean)

        # Phase 7: Write output
        write_output(df_clean, kpis)

        # Phase 8: Validate
        all_passed = validate_pipeline(df_clean, df_product)

        pipeline_end  = datetime.now()
        duration_secs = (pipeline_end - pipeline_start).total_seconds()

        logger.info(f"\n  Pipeline Duration  : {duration_secs:.1f} seconds")
        logger.info(f"  Final Row Count    : {len(df_clean):,}")
        logger.info(f"  Output Location    : {CURATED_PATH}")

        if not all_passed:
            sys.exit(1)

    except Exception as e:
        logger.exception(f"Pipeline failed with error: {e}")
        sys.exit(1)


# ──────────────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    run_pipeline()

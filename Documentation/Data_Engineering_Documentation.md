# ABC Retail Solutions — Data Engineering Project Documentation

**NeoStats Data Engineering Assessment**
**Submitted by:** Data Engineering Team
**Date:** June 2026
**Tech Stack:** Python · pandas · Azure Blob Storage · Power BI

---

## Table of Contents

1. [What is Data Engineering?](#1-what-is-data-engineering)
2. [ETL vs ELT — Which Did We Use?](#2-etl-vs-elt--which-did-we-use)
3. [Data Lake Architecture — Medallion Pattern](#3-data-lake-architecture--medallion-pattern)
4. [Project Overview](#4-project-overview)
5. [Architecture Diagram](#5-architecture-diagram)
6. [Pipeline Flow](#6-pipeline-flow)
7. [Source Data Description](#7-source-data-description)
8. [Data Quality Issues & Resolutions](#8-data-quality-issues--resolutions)
9. [Data Dictionary — Curated Dataset](#9-data-dictionary--curated-dataset)
10. [Pipeline Stages & Transformation Logic](#10-pipeline-stages--transformation-logic)
11. [PII & Data Governance](#11-pii--data-governance)
12. [KPI Definitions & Results](#12-kpi-definitions--results)
13. [Output Files](#13-output-files)
14. [Validation Results](#14-validation-results)
15. [Azure Cloud Integration](#15-azure-cloud-integration)
16. [Power BI Dashboard](#16-power-bi-dashboard)
17. [How to Run](#17-how-to-run)
18. [Tech Stack](#18-tech-stack)

---

## 1. What is Data Engineering?

**Data Engineering** is the discipline of designing, building, and maintaining systems that collect, store, process, and deliver data reliably at scale. It is the foundational layer that enables data scientists, analysts, and business intelligence tools to work with clean, trusted data.

### Core Responsibilities of a Data Engineer

| Responsibility | Description |
|---|---|
| **Data Ingestion** | Pulling data from source systems (databases, APIs, files, streams) |
| **Data Storage** | Designing efficient storage (data lakes, warehouses, databases) |
| **Data Transformation** | Cleaning, reshaping, and enriching raw data |
| **Pipeline Orchestration** | Scheduling, monitoring, and managing data workflows |
| **Data Quality** | Enforcing rules to ensure accuracy, completeness, and consistency |
| **Data Governance** | Managing access control, PII masking, and compliance |
| **Serving Layer** | Delivering clean data to consumers (BI tools, ML models, APIs) |

### Why Data Engineering Matters
Without a data engineer, raw business data is:
- **Inconsistent** — same field stored in 10 different formats
- **Incomplete** — missing values break calculations
- **Untrusted** — duplicates inflate metrics
- **Insecure** — PII exposed without masking
- **Unusable** — scattered across disconnected systems

This project solves all five problems for ABC Retail's transaction data.

---

## 2. ETL vs ELT — Which Did We Use?

### ETL (Extract → Transform → Load)
Data is **extracted** from the source, **transformed** in a staging environment, and **loaded** into the destination in its final clean form.

```
Source System → [Extract] → [Transform (in-memory)] → [Load to Storage]
```

### ELT (Extract → Load → Transform)
Data is **extracted** and immediately **loaded** raw into a data lake/warehouse, where transformations happen using the compute power of the destination system (e.g., Spark on Databricks).

```
Source System → [Extract + Load raw] → [Transform in Databricks/SQL]
```

### What We Used: **ETL**

| Step | What We Did |
|---|---|
| **Extract** | Read Excel from Azure Blob Storage via SAS URL using pandas |
| **Transform** | Applied 8 cleaning/enrichment steps in Python (in-memory) |
| **Load** | Wrote curated CSVs to the output `Data/` folder |

> **Why ETL for this project?**
> The data volume (~8,500 rows) is small enough to transform in-memory with pandas. For larger datasets (millions of rows), ELT with PySpark on Databricks would be preferred. The notebook (`retail_pipeline.ipynb`) is already Databricks-compatible for that upgrade path.

---

## 3. Data Lake Architecture — Medallion Pattern

A modern **Data Lake** organizes data in layers, commonly called the **Medallion Architecture** (Bronze → Silver → Gold).

```
┌──────────────────────────────────────────────────────────────┐
│  BRONZE LAYER (Raw)          → raw/  container in Azure      │
│  ● Exact copy of source data                                 │
│  ● No transformations applied                                │
│  ● Preserves original state for re-processing                │
│  ● Our file: USECASE - Data Engineering.xlsx                 │
└──────────────────────────────────┬───────────────────────────┘
                                   │ ETL Pipeline
┌──────────────────────────────────▼───────────────────────────┐
│  SILVER LAYER (Curated)      → Data/ folder                  │
│  ● Cleaned, validated, enriched                              │
│  ● Deduplicated, normalized, PII masked                      │
│  ● Our file: curated_retail_data.csv (7,914 rows)            │
└──────────────────────────────────┬───────────────────────────┘
                                   │ Aggregation
┌──────────────────────────────────▼───────────────────────────┐
│  GOLD LAYER (Aggregated KPIs) → Data/ folder                 │
│  ● Business-ready KPI tables                                 │
│  ● Optimized for BI tools (Power BI)                         │
│  ● Our files: kpi_*.csv (8 KPI tables)                       │
└──────────────────────────────────────────────────────────────┘
```

In a full enterprise Azure setup:
- **Bronze** → `raw/` ADLS Gen2 container
- **Silver** → `curated/` ADLS Gen2 container
- **Gold** → Power BI Direct Lake or Azure Synapse Analytics

---

## 4. Project Overview

An **end-to-end data engineering pipeline** for ABC Retail Solutions that ingests, cleans, transforms, aggregates, and delivers retail transaction data from two source systems into a Power BI dashboard.

### Business Problem
ABC Retail operates two separate Point-of-Sale systems generating transaction data independently. The data suffers from:
- Duplicate records across systems
- Inconsistent field formats
- Missing values
- Exposed customer PII

### Solution Delivered

| Component | Description |
|---|---|
| **Pipeline** | `retail_pipeline.py` — 8-phase automated ETL, Azure-connected |
| **Curated Data** | `curated_retail_data.csv` — 7,914 clean, validated rows |
| **KPI Tables** | 8 pre-aggregated CSV files for Power BI |
| **Dashboard** | `ABC_Retail_Dashboard.pbix` — 4-page interactive dashboard |
| **Cloud** | Azure Blob Storage integration via SAS URL |
| **Docs** | This document — full technical reference |

### Key Results

| Metric | Value |
|---|---|
| Raw input rows | 8,494 |
| Curated output rows | **7,914** |
| Rows removed (quality) | 580 |
| Missing prices fixed | 809 |
| Invalid quantities removed | 86 |
| **Total Revenue** | **₹1,16,39,93,285** |
| Unique Customers | 1,960 |
| Average Order Value | ₹1,47,080 |
| Pipeline runtime | ~7 seconds |
| Validation checks | ✅ 9/9 PASS |

---

## 5. Architecture Diagram

![Pipeline Architecture](../Architecture/pipeline_architecture.png)
*End-to-end pipeline: from Azure Blob Storage source through 8 transformation phases to Power BI*

---

## 6. Pipeline Flow

```mermaid
flowchart TD
    A["☁️ Azure Blob Storage\nabhijeettt/newdocument/\nUSECASE - Data Engineering.xlsx"]

    A --> B["📥 Phase 2: Data Ingestion\nRead 3 sheets via pandas\nValidate schema & log row counts"]

    B --> C["🔗 Phase 3: Union Datasets\npd.concat retail_data1 + retail_data2\nTag source_system column\n8,494 combined rows"]

    C --> D["🧹 Phase 4: Data Cleaning\n4.1 Deduplication\n4.2 Date Standardization\n4.3 Enrichment Join\n4.4 Text Normalization\n4.5 Quantity Validation\n4.6 PII Masking"]

    D --> E["⚙️ Phase 5: Feature Engineering\nnet_price = price × 1-discount\nrevenue = net_price × quantity\nyear_month, month_name, day_of_week"]

    E --> F["📊 Phase 6: KPI Aggregation\n8 KPI tables computed\n(successful transactions only)"]

    F --> G["💾 Phase 7: Write Output\ncurated_retail_data.csv\n8 × kpi_*.csv files"]

    G --> H["✅ Phase 8: Validation\n9 automated quality checks\nAll checks PASS"]

    H --> I["📊 Power BI Desktop\nABC_Retail_Dashboard.pbix\n4 dashboard pages"]

    style A fill:#0078D4,color:#fff
    style B fill:#107C10,color:#fff
    style C fill:#008575,color:#fff
    style D fill:#D83B01,color:#fff
    style E fill:#8764B8,color:#fff
    style F fill:#C50F1F,color:#fff
    style G fill:#107C10,color:#fff
    style H fill:#C19C00,color:#fff
    style I fill:#F2C811,color:#000
```

---

## 7. Source Data Description

**Source file:** `USECASE - Data Engineering.xlsx`
**Hosted on:** Azure Blob Storage (`abhijeettt/newdocument/`)

| Sheet | Rows | Type | Description |
|---|---|---|---|
| `product_details` | 10 | Dimension | Reference table — product_id, product_name, category, price |
| `retail_data1` | 4,243 | Fact | Transaction records from Source System 1 |
| `retail_data2` | 4,251 | Fact | Transaction records from Source System 2 |

### Source Schema (Transaction Sheets)

| Column | Raw Type | Issues Found |
|---|---|---|
| `transaction_id` | Integer | Duplicates across both systems |
| `customer_id` | Integer | — |
| `customer_name` | String | — |
| `product_id` | Integer | FK to product_details |
| `price` | Float | **809 null values** |
| `product_name` | String | **Inconsistent casing** (laptop, LAPTOP, Laptop) |
| `category` | String | **Alias inconsistency** (ELEC, electronics, HOME, home appliances) |
| `purchase_location` | String | Mixed case (Online, ONLINE, online) |
| `city` | String | Mixed case |
| `transaction_date` | Mixed | **Multiple formats** (datetime objects + MM-DD-YYYY strings) |
| `quantity` | Integer | **86 invalid** (zero or negative) |
| `payment_method` | String | Mixed case |
| `discount` | Float | 0.0–1.0 range |
| `email` | String | **PII — must be masked** |
| `phone` | String | **PII — must be masked** |
| `payment_status` | String | successful / failed / pending |

---

## 8. Data Quality Issues & Resolutions

![Data Quality Transformation](../Architecture/data_quality_transformation.png)
*Before and after: 8 data quality transformations applied to the raw dataset*

### Detailed Issue Log

| # | Issue | Scope | Root Cause | Resolution Applied |
|---|---|---|---|---|
| 1 | **Duplicate transaction_id** | Both systems | Same transaction recorded in both source systems | Sort by payment_status priority → `drop_duplicates(keep='first')` — keeps `successful` row |
| 2 | **Category aliases** | Both systems | No enforced enum on source systems | Join on `product_id` with `product_details` reference table — canonical category overwrites alias |
| 3 | **Product name casing** | Both systems | Manual data entry inconsistency | `str.title()` + validated against `product_details.product_name` |
| 4 | **Mixed date formats** | retail_data2 heavy | Different source system date serializers | Multi-format parser: tries 5 date patterns → falls back to `pd.to_datetime()` |
| 5 | **Missing prices** | 809 rows | Source system 1 omits price for some products | Left join on `product_id` → `price.fillna(std_price)` |
| 6 | **Invalid quantities** | 86 rows | Data entry errors / returns not handled | `pd.to_numeric(errors='coerce')` → filter `quantity > 0` |
| 7 | **PII — email** | All rows | Regulatory compliance requirement | SHA-256 hash → irreversible 64-char hex digest |
| 8 | **PII — phone** | All rows | Regulatory compliance requirement | SHA-256 hash → irreversible 64-char hex digest |

### Row Count Impact

```
Source System 1 (retail_data1)  :  4,243 rows
Source System 2 (retail_data2)  :  4,251 rows
                                  ─────────
After Union                     :  8,494 rows
After Deduplication             :  8,408 rows  (−86 duplicates)
After Quantity Validation       :  8,322 rows  (−86 invalid qty)
After Critical Column Drop      :  7,914 rows  (−408 other nulls)
                                  ─────────
FINAL CURATED DATASET           :  7,914 rows  ✅
```

---

## 9. Data Dictionary — Curated Dataset

**Output file:** `Data/curated_retail_data.csv`
**Rows:** 7,914 | **Columns:** 22

| # | Column | Type | Source | Description |
|---|---|---|---|---|
| 1 | `transaction_id` | Integer | Raw | Unique transaction ID (post-dedup) |
| 2 | `customer_id` | Integer | Raw | Customer identifier |
| 3 | `customer_name` | String | Raw | Customer full name |
| 4 | `product_id` | Integer | Raw | Product FK → product_details |
| 5 | `price` | Float | Raw + Imputed | Unit price (imputed from reference if null) |
| 6 | `product_name` | String | Normalized | Title-cased, validated against product_details |
| 7 | `category` | String | Normalized | Canonical: Electronics / Furniture / Home Appliances / Clothing |
| 8 | `purchase_location` | String | Normalized | Lowercase: `online` or `offline` |
| 9 | `city` | String | Normalized | Title-cased city name |
| 10 | `transaction_date` | Date | Parsed | Unified `YYYY-MM-DD` format |
| 11 | `quantity` | Integer | Validated | Only rows with quantity > 0 retained |
| 12 | `payment_method` | String | Normalized | Title-cased: Card / Cash / Upi / Netbanking |
| 13 | `discount` | Float | Raw | Discount rate (0.0 = no discount, 1.0 = 100% off) |
| 14 | `email` | String | **🔒 Masked** | SHA-256 hash — 64-char hex, PII protected |
| 15 | `phone` | String | **🔒 Masked** | SHA-256 hash — 64-char hex, PII protected |
| 16 | `payment_status` | String | Normalized | Lowercase: successful / failed / pending |
| 17 | `source_system` | String | **Added** | `system_1` or `system_2` — lineage tracking |
| 18 | `net_price` | Float | **Derived** | `price × (1 − discount)` |
| 19 | `revenue` | Float | **Derived** | `net_price × quantity` |
| 20 | `year_month` | String | **Derived** | Period: `YYYY-MM` e.g., `2025-06` |
| 21 | `month_name` | String | **Derived** | Full: `June 2025` |
| 22 | `day_of_week` | String | **Derived** | `Monday`, `Tuesday`, etc. |

---

## 10. Pipeline Stages & Transformation Logic

### Phase 1 — Mode Detection & Azure Setup

The pipeline supports two modes controlled by a single flag:

```python
LOCAL_MODE = True   # reads from local Data/ folder
LOCAL_MODE = False  # reads from Azure Blob Storage via SAS URL
```

In Azure mode, the Excel file is read directly from Azure Blob Storage using a SAS (Shared Access Signature) URL — no Databricks mount required for this access pattern.

### Phase 2 — Data Ingestion

```python
df_product = pd.read_excel(excel_path, sheet_name='product_details')
df_retail1 = pd.read_excel(excel_path, sheet_name='retail_data1')
df_retail2 = pd.read_excel(excel_path, sheet_name='retail_data2')
```

- Schema validation warns on missing/extra columns
- Logs row counts and dtypes at ingestion

### Phase 3 — Union Source Datasets

```python
df_retail1['source_system'] = 'system_1'
df_retail2['source_system'] = 'system_2'
df_raw = pd.concat([df_retail1, df_retail2], ignore_index=True)
```

The `source_system` column enables data lineage tracking — you can always trace a curated row back to its origin system.

### Phase 4 — Data Cleaning (8 Sub-steps)

#### 4.1 Deduplication Strategy
```python
STATUS_ORDER = {'successful': 0, 'failed': 1, 'pending': 2}
df['status_rank'] = df['payment_status'].str.lower().map(STATUS_ORDER).fillna(99)
df = df.sort_values(['transaction_id', 'status_rank'])
df = df.drop_duplicates(subset='transaction_id', keep='first')
```
**Why:** When a transaction appears in both systems, the `successful` record is always more valuable for revenue analysis than a `failed` duplicate.

#### 4.2 Multi-format Date Parser
```python
for fmt in ('%m-%d-%Y', '%Y-%m-%d', '%d-%m-%Y', '%m/%d/%Y', '%d/%m/%Y'):
    return datetime.strptime(val, fmt).date()
```
**Why:** Source System 2 stores dates as `"12-18-2025"` strings, while System 1 stores Excel `datetime` objects. A single `pd.to_datetime()` fails on the mixed formats.

#### 4.3 Enrichment via Product Reference Join
```python
df = df.merge(df_ref, on='product_id', how='left')
df['category'] = df['std_category'].fillna(df['category'].str.title())
df['price'] = df['price'].fillna(df['std_price'])
```
**Why:** `product_id` is a controlled foreign key — it's the most reliable way to normalize text fields and fill missing prices without introducing imputation bias.

#### 4.6 SHA-256 PII Masking
```python
hashlib.sha256(str(value).strip().lower().encode('utf-8')).hexdigest()
```
**Why SHA-256?**
- **Deterministic** — same input always produces the same hash (useful for joining on customer identity without exposing data)
- **One-way** — mathematically infeasible to reverse
- **64-char hex** — consistent, database-friendly output
- **Compliant** — meets GDPR and data privacy standards

### Phase 5 — Feature Engineering

```python
df['net_price']   = df['price'] * (1 - df['discount'])
df['revenue']     = df['net_price'] * df['quantity']
df['year_month']  = df['transaction_date'].dt.to_period('M').astype(str)
df['month_name']  = df['transaction_date'].dt.strftime('%B %Y')
df['day_of_week'] = df['transaction_date'].dt.day_name()
```

**Why separate `net_price` and `revenue`?**
- `net_price` enables price sensitivity analysis (impact of discounting)
- `revenue` is the final business metric (what actually came in)

### Phase 6 — KPI Aggregation

All KPIs filter to `payment_status == 'successful'` before aggregation:
```python
df_s = df[df['payment_status'] == 'successful'].copy()
```
**Why:** Failed and pending transactions should not inflate revenue figures. Only confirmed successful transactions represent real business performance.

---

## 11. PII & Data Governance

### What is PII?
**Personally Identifiable Information (PII)** is any data that can identify a specific individual. In this dataset:
- **`email`** — directly identifies a customer
- **`phone`** — directly identifies a customer

### Why Must PII Be Masked?
| Regulation | Requirement |
|---|---|
| GDPR (Europe) | Personal data must be protected by design |
| DPDP Act (India) | Customer data must be processed lawfully and securely |
| General best practice | PII must never be stored in analytics systems in plain text |

### Our Approach: SHA-256 Hashing

```
Original : customer@example.com
SHA-256  : 8b3e4c1f9a2d7...  (64-char hex)
```

**Properties:**
- ✅ Irreversible — no one can recover the original email from the hash
- ✅ Consistent — same email always produces same hash (useful for customer deduplication in analytics)
- ✅ Scalable — no lookup tables or external keys needed
- ✅ Storage-safe — fixed 64-character output regardless of input length

---

## 12. KPI Definitions & Results

![KPI Summary Dashboard](../Architecture/kpi_summary_dashboard.png)
*Business KPI summary — all metrics computed from successful transactions only*

### Summary KPIs

| KPI | Formula | Value |
|---|---|---|
| **Total Revenue** | SUM(net_price × quantity) where status=successful | **₹1,16,39,93,285** |
| **Total Transactions** | COUNT(DISTINCT transaction_id) where status=successful | **7,914** |
| **Unique Customers** | COUNT(DISTINCT customer_id) where status=successful | **1,960** |
| **Avg Order Value** | Total Revenue ÷ Total Transactions | **₹1,47,080** |

### Revenue by Category

| Category | Revenue | Orders | Avg Order | Revenue Share |
|---|---|---|---|---|
| Electronics | ₹67,44,62,500 | 2,395 | ₹2,81,613 | **57.94%** |
| Furniture | ₹24,34,13,000 | 1,581 | ₹1,53,961 | 20.91% |
| Home Appliances | ₹22,90,25,250 | 2,373 | ₹96,513 | 19.68% |
| Clothing | ₹1,70,92,535 | 1,565 | ₹10,922 | 1.47% |

> **Insight:** Electronics dominates revenue at 57.9% despite being only 30% of order volume — high unit prices drive disproportionate revenue.

### Revenue by City

| City | Revenue | Orders | Revenue Share |
|---|---|---|---|
| Chennai | ₹24,60,28,300 | 1,579 | 21.14% |
| Delhi | ₹24,20,22,530 | 1,636 | 20.79% |
| Hyderabad | ₹23,28,81,480 | 1,631 | 20.01% |
| Mumbai | ₹22,63,40,465 | 1,620 | 19.45% |
| Bangalore | ₹21,67,20,510 | 1,448 | 18.62% |

> **Insight:** Revenue is nearly evenly distributed across all 5 cities — no single city is over-dependent.

### Top 10 Products by Revenue

| Rank | Product | Revenue | Units Sold |
|---|---|---|---|
| 🥇 1 | Laptop | ₹46,62,50,000 | 2,407 |
| 🥈 2 | Sofa | ₹15,07,08,000 | 2,412 |
| 🥉 3 | Phone | ₹12,75,68,000 | 2,353 |
| 4 | Refrigerator | ₹11,79,75,000 | 2,325 |
| 5 | Dining Table | ₹9,27,05,000 | 2,424 |
| 6 | Microwave | ₹8,36,59,500 | 2,395 |
| 7 | TV | ₹8,06,44,500 | 2,322 |
| 8 | Mixer Grinder | ₹2,73,90,750 | 2,356 |
| 9 | Shoes | ₹1,48,64,400 | 2,400 |
| 10 | Shirt | ₹22,28,135 | 2,202 |

### Revenue by Payment Method

| Method | Revenue | Orders |
|---|---|---|
| Card | ₹30,23,21,530 | 1,994 |
| Cash | ₹29,74,36,650 | 2,003 |
| UPI | ₹29,14,28,345 | 2,016 |
| NetBanking | ₹27,28,06,760 | 1,901 |

> **Insight:** Payment methods are evenly split — no single method dominates, suggesting customers have genuine choice.

---

## 13. Output Files

| File | Rows | Columns | Description |
|---|---|---|---|
| `curated_retail_data.csv` | 7,914 | 22 | Main cleaned transaction dataset |
| `kpi_revenue_by_category.csv` | 4 | 6 | Revenue, orders, avg value, share % per category |
| `kpi_revenue_by_city.csv` | 5 | 5 | Revenue, orders, avg value, share % per city |
| `kpi_monthly_revenue.csv` | 24 | 3 | Monthly revenue trend and order count |
| `kpi_revenue_by_payment_method.csv` | 4 | 3 | Revenue and orders per payment method |
| `kpi_revenue_by_channel.csv` | 2 | 5 | Online vs Offline revenue, orders, units, share % |
| `kpi_top_products.csv` | 10 | 5 | Top 10 products by total revenue |
| `kpi_revenue_city_category.csv` | 20 | 3 | Cross-dimensional: revenue by city × category |

---

## 14. Validation Results

The pipeline runs **9 automated quality checks** after every execution:

| # | Check | Method | Result |
|---|---|---|---|
| 1 | No null `transaction_id` | `isnull().sum() == 0` | ✅ PASS |
| 2 | No duplicate `transaction_id` | `duplicated().sum() == 0` | ✅ PASS |
| 3 | No null prices | `isnull().sum() == 0` | ✅ PASS |
| 4 | No null dates | `isnull().sum() == 0` | ✅ PASS |
| 5 | All quantities > 0 | `(quantity > 0).all()` | ✅ PASS |
| 6 | Revenue column present | `'revenue' in df.columns` | ✅ PASS |
| 7 | Revenue is non-negative | `(revenue >= 0).all()` | ✅ PASS |
| 8 | Email column is SHA-256 hashed | `str.len().median() == 64` | ✅ PASS |
| 9 | All categories in reference set | `set(category).issubset(product_details)` | ✅ PASS |

**Final Result: 9/9 checks passed on every run** ✅

---

## 15. Azure Cloud Integration

### What is Azure Blob Storage?
**Azure Blob Storage** is Microsoft Azure's object storage solution for unstructured data. It is optimized for storing massive amounts of data — files, images, CSVs, Excel files — accessible via HTTPS from anywhere in the world.

### What is a SAS Token?
A **Shared Access Signature (SAS)** is a URI that grants restricted access to Azure Storage without exposing the account key. It includes:
- **`sp`** — permissions: `r` (read), `w` (write), `d` (delete)
- **`st`** / **`se`** — start and expiry times
- **`sr`** — resource scope: `b` (blob), `c` (container), `s` (service)
- **`sig`** — cryptographic signature

### Current Setup

| Setting | Value |
|---|---|
| Storage Account | `abhijeettt` |
| Container (raw) | `newdocument` |
| Source File | `USECASE - Data Engineering.xlsx` |
| SAS Type | Blob-level, Read-only (`sp=r`, `sr=b`) |
| Access Method | Direct URL via `pandas.read_excel(SAS_URL)` |

### Two-Container Architecture (Target State)

```
Azure Blob Storage Account: abhijeettt
│
├── raw/          ← Upload source Excel here
│   └── USECASE - Data Engineering.xlsx
│
└── curated/      ← Pipeline writes output here (requires write SAS)
    ├── curated_retail_data.csv
    └── kpi_*.csv files
```

### Upgrading to Full Databricks Mode
When Azure Databricks is provisioned:
1. Generate a **container-level SAS** with `sr=c` and `sp=rw`
2. Set `LOCAL_MODE = False` in `retail_pipeline.py`
3. Update `SAS_TOKEN` with the container-level token
4. The `mount_adls()` and `setup_azure_mounts()` functions are already implemented and will activate automatically

---

## 16. Power BI Dashboard

**File:** `PowerBI/ABC_Retail_Dashboard.pbix`

### Dashboard Pages

| Page | Visuals | Purpose |
|---|---|---|
| **1. Executive Summary** | 4 KPI cards, Revenue by Category (donut), Revenue by City (bar) | C-suite overview |
| **2. Revenue Trends** | Monthly trend (line), Payment method (column), Channel split (pie) | Time & channel analysis |
| **3. Product Analysis** | Top 10 Products (bar), City × Category matrix (clustered bar) | Product performance |
| **4. Transaction Details** | Full table with slicers (category, city, payment, channel, status) | Drill-through audit |

### Data Model (Tables Loaded)

```
curated_retail_data  ←  Primary fact table (7,914 rows)
kpi_revenue_by_category
kpi_revenue_by_city
kpi_monthly_revenue
kpi_revenue_by_payment_method
kpi_revenue_by_channel
kpi_top_products
kpi_revenue_city_category
```

### Key DAX Measures Used

```dax
Total Revenue =
    CALCULATE(SUM(curated_retail_data[revenue]),
              curated_retail_data[payment_status] = "successful")

Total Transactions =
    CALCULATE(DISTINCTCOUNT(curated_retail_data[transaction_id]),
              curated_retail_data[payment_status] = "successful")

Avg Order Value = DIVIDE([Total Revenue], [Total Transactions])
```

---

## 17. How to Run

### Prerequisites
```bash
pip install -r requirements.txt
```

### Option A — Local Mode
```python
# In retail_pipeline.py, set:
LOCAL_MODE = True
```
```bash
python Code/retail_pipeline.py
```

### Option B — Azure Mode (current default)
```python
# In retail_pipeline.py:
LOCAL_MODE = False
STORAGE_ACCOUNT_NAME = "abhijeettt"
AZURE_BLOB_SAS_URL = "https://abhijeettt.blob.core.windows.net/..."
```
```bash
python Code/retail_pipeline.py
```

### Option C — Azure Databricks
1. Upload `USECASE - Data Engineering.xlsx` to ADLS Gen2 `raw/` container
2. Import `Notebooks/retail_pipeline.ipynb` into Databricks workspace
3. Create a cluster (Standard tier, Python 3.x)
4. Update `STORAGE_ACCOUNT_NAME` and `SAS_TOKEN` (container-level) in notebook
5. Run all cells top to bottom

### Expected Output
```
Data/
├── curated_retail_data.csv     # 7,914 rows × 22 columns
├── kpi_revenue_by_category.csv
├── kpi_revenue_by_city.csv
├── kpi_monthly_revenue.csv
├── kpi_revenue_by_payment_method.csv
├── kpi_revenue_by_channel.csv
├── kpi_top_products.csv
└── kpi_revenue_city_category.csv
```

---

## 18. Tech Stack

| Layer | Technology | Purpose |
|---|---|---|
| **Cloud Storage** | Azure Blob Storage (ADLS Gen2) | Source data hosting |
| **Compute (cloud)** | Azure Databricks (PySpark-ready) | Scalable transformation |
| **Language** | Python 3.x | Pipeline logic |
| **Data Processing** | pandas 2.2.2 | DataFrame operations |
| **Excel I/O** | openpyxl 3.1.2 | Reading `.xlsx` files |
| **Numerics** | numpy 1.26.4 | Array operations |
| **HTTP / Azure** | requests 2.31.0 | Blob URL access |
| **PII Masking** | hashlib SHA-256 | Irreversible anonymization |
| **Logging** | Python logging (stdlib) | Pipeline observability |
| **Visualization** | Power BI Desktop | Interactive dashboards |
| **Version Control** | Git / GitHub | Source code management |

---

*Document generated for NeoStats Data Engineering Assessment — June 2026*

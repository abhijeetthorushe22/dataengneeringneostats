# 🛒 ABC Retail Solutions — Data Engineering Pipeline

[![Azure](https://img.shields.io/badge/Cloud-Azure-0078D4?logo=microsoftazure)](https://azure.microsoft.com)
[![Databricks](https://img.shields.io/badge/Compute-Azure%20Databricks-FF3621?logo=databricks)](https://azure.microsoft.com/en-us/products/databricks)
[![PySpark](https://img.shields.io/badge/Language-PySpark%20%2F%20Python-E25A1C?logo=apachespark)](https://spark.apache.org)
[![Power BI](https://img.shields.io/badge/Visualization-Power%20BI-F2C811?logo=powerbi)](https://powerbi.microsoft.com)

---

## 📋 Project Overview

An **end-to-end Azure-native data engineering pipeline** built for ABC Retail Solutions. The pipeline ingests raw retail transaction data from two source systems, applies comprehensive cleaning and transformation using **PySpark on Azure Databricks**, stores curated output in **Azure Data Lake Storage Gen2 (ADLS Gen2)**, and connects to **Power BI** for interactive business dashboards.

---

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                      Azure Free Trial Subscription                  │
│                                                                     │
│  ┌─────────────┐    ┌──────────────────────┐    ┌───────────────┐  │
│  │  Local PC   │───▶│   ADLS Gen2 /raw/    │───▶│  Databricks   │  │
│  │  .xlsx file │    │  - retail_data1      │    │  PySpark      │  │
│  └─────────────┘    │  - retail_data2      │    │  Notebook     │  │
│                     │  - product_details   │    └──────┬────────┘  │
│                     └──────────────────────┘           │           │
│                                                        ▼           │
│                     ┌──────────────────────┐    ┌───────────────┐  │
│                     │  ADLS Gen2 /curated/ │◀───│  Transform,   │  │
│                     │  curated_retail.csv  │    │  Aggregate,   │  │
│                     │  kpi_*.csv files     │    │  KPIs         │  │
│                     └──────────┬───────────┘    └───────────────┘  │
│                                │                                   │
│                                ▼                                   │
│                     ┌──────────────────────┐                       │
│                     │     Power BI         │                       │
│                     │  (ADLS Gen2 Direct)  │                       │
│                     └──────────────────────┘                       │
└─────────────────────────────────────────────────────────────────────┘
```

---

## 📂 Repository Structure

```
neostatsdataegneering/
├── Code/
│   └── retail_pipeline.py                    ← End-to-end pipeline (Azure + local)
├── Notebooks/
│   └── retail_pipeline.ipynb                 ← Databricks/Jupyter notebook
├── Data/
│   ├── USECASE - Data Engineering.xlsx       ← Source data (3 sheets)
│   ├── curated_retail_data.csv               ← Cleaned output (7,914 rows)
│   ├── kpi_revenue_by_category.csv
│   ├── kpi_revenue_by_city.csv
│   ├── kpi_monthly_revenue.csv
│   ├── kpi_revenue_by_payment_method.csv
│   ├── kpi_revenue_by_channel.csv
│   ├── kpi_top_products.csv
│   └── kpi_revenue_city_category.csv
├── Documentation/
│   ├── Data_Engineering_Documentation.md     ← Full project documentation
│   └── Data Engineering - Retail Data Use Case Instructions.docx
├── PowerBI/
│   └── ABC_Retail_Dashboard.pbix             ← Power BI dashboard (4 pages)
├── Architecture/
│   ├── architecture_diagram.png
│   └── data_flow_diagram.png
├── requirements.txt                          ← Python dependencies
├── .gitignore
└── README.md
```

---

## 📊 Data Sources

| Sheet | Rows | Description |
|---|---|---|
| `product_details` | 10 | Dimension table — product_id, name, category, standard price |
| `retail_data1` | 4,243 | Transactions from Source System 1 |
| `retail_data2` | 4,251 | Transactions from Source System 2 |

---

## 🔧 Data Quality Issues Addressed

| Issue | Strategy |
|---|---|
| Duplicate `transaction_id` rows | Keep `successful` payment_status; drop rest |
| Inconsistent category names (`ELEC`, `FURN`, `home appliances`) | Normalize via `product_id` join with `product_details` |
| Inconsistent product name casing (`laptop`, `LAPTOP`) | Title-case + reference table validation |
| Mixed date formats (`datetime` object + `MM-DD-YYYY` strings) | Flexible multi-format parser → unified `yyyy-MM-dd` |
| Missing prices (`None`) | Impute from `product_details` via `product_id` |
| Invalid quantities (`<= 0`) | Remove flagged rows |
| PII — `email`, `phone` | SHA-256 hash masking |

---

## 📈 Business KPIs

| KPI | Granularity |
|---|---|
| Total Revenue | Overall |
| Revenue by Category | Electronics, Clothing, Furniture, Home Appliances |
| Revenue by City | Bangalore, Delhi, Mumbai, Chennai, Hyderabad |
| Monthly Revenue Trend | YYYY-MM time series |
| Revenue by Payment Method | UPI, Card, Cash, NetBanking |
| Revenue by Channel | Online vs Offline |
| Top 10 Products by Revenue | Product-level |
| Revenue by City × Category | Cross-dimensional |

**Derived Columns:**
- `net_price = price × (1 − discount)`
- `revenue = net_price × quantity`

---

## 🚀 Setup & Execution

### Prerequisites

- Azure Free Trial subscription
- Azure Databricks workspace (`Standard` tier)
- Azure Blob Storage / ADLS Gen2 account
- Power BI Desktop (free download)

### Step 1 — Azure Resource Setup

```bash
# Create Resource Group
az group create --name rg-retail-pipeline --location eastus

# Create ADLS Gen2 Storage Account
az storage account create \
  --name retaildatalakeabc \
  --resource-group rg-retail-pipeline \
  --location eastus \
  --sku Standard_LRS \
  --kind StorageV2 \
  --hierarchical-namespace true

# Create containers
az storage container create --name raw     --account-name retaildatalakeabc
az storage container create --name curated --account-name retaildatalakeabc
```

### Step 2 — Upload Source Data to ADLS Gen2

Upload `USECASE - Data Engineering.xlsx` to the `raw/` container via:
- Azure Portal → Storage Account → Containers → raw → Upload
- Or Azure Storage Explorer
- Or Azure CLI: `az storage blob upload --file "USECASE - Data Engineering.xlsx" --container-name raw --account-name retaildatalakeabc`

### Step 3 — Configure Databricks

1. Create an Azure Databricks workspace in your resource group
2. Create a cluster (Standard, Python 3.x)
3. Import `Notebooks/retail_pipeline.ipynb` into Databricks
4. Update the configuration variables:
   ```python
   STORAGE_ACCOUNT_NAME = "retaildatalakeabc"
   SAS_TOKEN            = "<your_sas_token_from_azure_portal>"
   ```

### Step 4 — Run the Pipeline

Execute all cells in `retail_pipeline.ipynb` top to bottom.  
Or run the Python script locally:

```bash
pip install pandas openpyxl
python Code/retail_pipeline.py
```

### Step 5 — Power BI Dashboard

1. Open **Power BI Desktop**
2. **Get Data** → **Azure** → **Azure Blob Storage**
3. Enter storage account URL: `https://retaildatalakeabc.blob.core.windows.net`
4. Navigate to the `curated/` container
5. Load `curated_retail_data.csv` and KPI CSVs
6. Build dashboard pages (see `PowerBI/ABC_Retail_Dashboard.pbix`)

---

## ✅ Validation Checks

The pipeline automatically runs these checks at the end:

| Check | Expected |
|---|---|
| No null `transaction_id` | ✅ Pass |
| No duplicate `transaction_id` | ✅ Pass |
| No null prices | ✅ Pass |
| No null dates | ✅ Pass |
| All quantities > 0 | ✅ Pass |
| Revenue column present & non-negative | ✅ Pass |
| Email hashed (SHA-256, 64 chars) | ✅ Pass |
| All categories normalized | ✅ Pass |
| Total revenue > 0 | ✅ Pass |

---

## 🛠️ Tech Stack

| Layer | Technology |
|---|---|
| Cloud | Microsoft Azure (Free Trial) |
| Storage | Azure Data Lake Storage Gen2 (ADLS Gen2) |
| Compute | Azure Databricks (PySpark) |
| Language | Python 3.x / PySpark |
| Libraries | `pandas`, `openpyxl`, `hashlib`, `logging` |
| Visualization | Power BI Desktop |
| Version Control | GitHub |

---

## 👤 Author  - Abhijeet Thorushe


**NeoStats Data Engineering Assessment**  
ABC Retail Solutions — Retail Sales Pipeline  
June 2025

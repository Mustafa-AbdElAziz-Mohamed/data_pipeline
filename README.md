# ⚙️ Data Pipeline — Automated ETL for Sales Analytics

[![CI](https://github.com/Mustafa-AbdElAziz-Mohamed/data_pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/Mustafa-AbdElAziz-Mohamed/data_pipeline/actions/workflows/ci.yml)

## What This Project Does
An automated ETL (Extract, Transform, Load) pipeline that:
- **Extracts** sales data from multiple sources (CSV + JSON)
- **Transforms** it by cleaning, validating, and enriching the data
- **Loads** it into a SQLite database with analytics-ready summary tables
- **Reports** by generating visualisation charts

## Pipeline Architecture

```
┌─────────────────────────────────────────────────────────┐
│                    DATA SOURCES                          │
│  sales_raw.csv (CRM export)   customers.json (API)      │
└────────────────┬────────────────────┬───────────────────┘
                 │                    │
                 ▼                    ▼
┌──────────────────────────────────────────────────────────┐
│                    EXTRACT                                │
│  Read CSV + Read JSON → load into DataFrames             │
└────────────────────────────┬─────────────────────────────┘
                             │
                             ▼
┌──────────────────────────────────────────────────────────┐
│                    TRANSFORM                              │
│  1. Fill missing prices with median                      │
│  2. Remove invalid quantities (< 0)                      │
│  3. Parse and validate dates                             │
│  4. Calculate: revenue, month, quarter, is_discounted    │
│  5. Merge sales + customer data                          │
└────────────────────────────┬─────────────────────────────┘
                             │
                             ▼
┌──────────────────────────────────────────────────────────┐
│                    VALIDATE                               │
│  Quality gate: 5 automated checks (all must pass)        │
└────────────────────────────┬─────────────────────────────┘
                             │
                             ▼
┌──────────────────────────────────────────────────────────┐
│                    LOAD                                   │
│  SQLite DB → 3 tables:                                   │
│    sales_fact | monthly_summary | region_summary         │
└────────────────────────────┬─────────────────────────────┘
                             │
                             ▼
┌──────────────────────────────────────────────────────────┐
│                    REPORT                                 │
│  6-chart dashboard: revenue trends, regions, products    │
└──────────────────────────────────────────────────────────┘
```

## How to Run

```bash
pip install -r requirements.txt
python pipeline.py
```

## Output Files
| File | Description |
|---|---|
| `sales_analytics.db` | SQLite database with 3 tables |
| `sales_report.png` | 6-chart analytics dashboard |
| `pipeline.log` | Full execution log with timestamps |

## Query the Database
```python
import sqlite3, pandas as pd

conn = sqlite3.connect('sales_analytics.db')

# Top regions by revenue
pd.read_sql("SELECT * FROM region_summary ORDER BY total_revenue DESC", conn)

# Monthly trend
pd.read_sql("SELECT * FROM monthly_summary ORDER BY month", conn)

conn.close()
```

## Key Concepts Used
- **ETL**: Extract → Transform → Load pattern
- **Data Quality**: automated validation before loading
- **Logging**: full audit trail with timestamps
- **SQLite**: embedded database, no server required
- **Data enrichment**: merging multiple sources into one fact table

## Author
Mustafa Abdelaziz — AI & Data Engineer
https://github.com/Mustafa-AbdElAziz-Mohamed

"""
Data Pipeline — Automated ETL for Sales Analytics
===================================================
Author   : Mustafa Abdelaziz
Goal     : Extract sales data from multiple sources → Transform & clean →
           Load into SQLite database → Generate analytics report
Pipeline : CSV Source + JSON Source → Clean → Merge → Validate → SQLite → Report
"""

# ─────────────────────────────────────────
# STEP 1: Imports
# ─────────────────────────────────────────
import os
import sys
import json
import sqlite3
import logging
import numpy as np
import pandas as pd
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from datetime import datetime, timedelta
import warnings
warnings.filterwarnings('ignore')

# ─────────────────────────────────────────
# STEP 2: Setup Logging
# ─────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s  [%(levelname)s]  %(message)s',
    datefmt='%H:%M:%S',
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler('pipeline.log', mode='w')
    ]
)
log = logging.getLogger(__name__)

log.info("=" * 60)
log.info("  ETL DATA PIPELINE — Sales Analytics")
log.info("=" * 60)

# ─────────────────────────────────────────
# STEP 3: EXTRACT — Generate & Read Sources
# ─────────────────────────────────────────
log.info("EXTRACT — Generating source data...")

np.random.seed(42)

# Source A: Main sales CSV (simulates CRM export)
def generate_sales_csv(path, n=500):
    regions     = ['UAE', 'KSA', 'Egypt', 'Kuwait', 'Qatar']
    products    = ['Software License', 'Support Plan', 'Consulting', 'Training', 'Hardware']
    sales_reps  = ['Ahmed', 'Sara', 'Mustafa', 'Fatima', 'Omar', 'Layla']

    start_date = datetime(2024, 1, 1)
    dates = [start_date + timedelta(days=np.random.randint(0, 365)) for _ in range(n)]

    df = pd.DataFrame({
        'sale_id':      [f'SALE-{i:04d}' for i in range(1, n+1)],
        'date':         [d.strftime('%Y-%m-%d') for d in dates],
        'region':       np.random.choice(regions, n),
        'product':      np.random.choice(products, n),
        'sales_rep':    np.random.choice(sales_reps, n),
        'quantity':     np.random.randint(1, 20, n),
        'unit_price':   np.random.uniform(500, 10000, n).round(2),
        'discount_pct': np.random.choice([0, 5, 10, 15, 20], n, p=[0.4,0.2,0.2,0.1,0.1]),
        'customer_id':  [f'CUST-{np.random.randint(1, 100):03d}' for _ in range(n)],
    })

    # Inject some data quality issues (realistic)
    df.loc[10:15, 'unit_price'] = None          # missing prices
    df.loc[20:22, 'quantity']   = -1             # invalid quantity
    df.loc[30, 'date']          = 'BAD-DATE'     # corrupt date

    df.to_csv(path, index=False)
    return df

# Source B: Customer info JSON (simulates CRM API response)
def generate_customer_json(path):
    customers = {}
    for i in range(1, 101):
        customers[f'CUST-{i:03d}'] = {
            'name':     f'Customer {i}',
            'tier':     np.random.choice(['Gold', 'Silver', 'Bronze'], p=[0.2, 0.3, 0.5]),
            'country':  np.random.choice(['UAE', 'KSA', 'Egypt', 'Kuwait', 'Qatar']),
            'industry': np.random.choice(['Technology', 'Finance', 'Healthcare', 'Retail', 'Government'])
        }
    with open(path, 'w') as f:
        json.dump(customers, f, indent=2)
    return customers

generate_sales_csv('sales_raw.csv')
generate_customer_json('customers.json')
log.info("  [Source A] sales_raw.csv created (500 rows)")
log.info("  [Source B] customers.json created (100 customers)")

# READ sources
df_sales = pd.read_csv('sales_raw.csv')
with open('customers.json') as f:
    customers_dict = json.load(f)

df_customers = pd.DataFrame.from_dict(customers_dict, orient='index')
df_customers.index.name = 'customer_id'
df_customers.reset_index(inplace=True)

log.info(f"  Sales shape     : {df_sales.shape}")
log.info(f"  Customers shape : {df_customers.shape}")

# ─────────────────────────────────────────
# STEP 4: TRANSFORM — Clean & Enrich
# ─────────────────────────────────────────
log.info("\nTRANSFORM — Cleaning and enriching data...")

raw_count = len(df_sales)

# 4a. Quarantine bad rows instead of silently filling/dropping them.
# Rows with missing/non-numeric prices produce null revenue; invalid
# quantities produce negative revenue; corrupt dates cannot be loaded.
df_sales['unit_price'] = pd.to_numeric(df_sales['unit_price'], errors='coerce')
df_sales['quantity'] = pd.to_numeric(df_sales['quantity'], errors='coerce')
df_sales['date'] = pd.to_datetime(df_sales['date'], errors='coerce')
df_sales['revenue'] = (df_sales['quantity'] * df_sales['unit_price'] *
                       (1 - df_sales['discount_pct'] / 100)).round(2)

def reject_reason(row):
    reasons = []
    if pd.isna(row['unit_price']) or pd.isna(row['revenue']):
        reasons.append('null/non-numeric revenue (missing unit_price)')
    if pd.notna(row['quantity']) and row['quantity'] <= 0:
        reasons.append('invalid quantity (negative revenue)')
    if pd.notna(row['revenue']) and row['revenue'] < 0:
        reasons.append('negative revenue')
    if pd.isna(row['date']):
        reasons.append('corrupt date')
    return '; '.join(reasons) if reasons else None

df_sales['reject_reason'] = df_sales.apply(reject_reason, axis=1)
pre_gate_count = len(df_sales)
df_rejects = df_sales[df_sales['reject_reason'].notna()].copy()
df_sales = df_sales[df_sales['reject_reason'].isna()].drop(columns=['reject_reason']).copy()
reject_count = len(df_rejects)
reject_rate = reject_count / pre_gate_count if pre_gate_count else 0
MAX_REJECT_RATE = float(os.environ.get('MAX_REJECT_RATE', '0.05'))
log.info(f"  Quarantined bad rows: {reject_count} ({reject_rate:.1%} of {pre_gate_count})")
if reject_count:
    df_rejects.to_csv('rejected_rows.csv', index=False)
    log.info("  Rejected rows written → rejected_rows.csv")
elif os.path.exists('rejected_rows.csv'):
    os.remove('rejected_rows.csv')

# 4b. Derive new columns on clean rows only
df_sales['month']        = df_sales['date'].dt.to_period('M').astype(str)
df_sales['quarter']      = df_sales['date'].dt.quarter.apply(lambda q: f'Q{q}')
df_sales['year']         = df_sales['date'].dt.year
df_sales['is_discounted'] = (df_sales['discount_pct'] > 0).astype(int)

# 4c. Merge with customer data
df_merged = df_sales.merge(df_customers, on='customer_id', how='left')

cleaned_count = len(df_merged)
log.info(f"  Rows: {raw_count} raw → {cleaned_count} clean + {reject_count} rejected")
log.info(f"  New columns: revenue, month, quarter, year, is_discounted, tier, industry")
log.info(f"  Total revenue: ${df_merged['revenue'].sum():,.0f}")

# ─────────────────────────────────────────
# STEP 5: VALIDATE — Data Quality Checks
# ─────────────────────────────────────────
log.info("\nVALIDATE — Running data quality checks...")

checks = {
    'No null revenue':       df_merged['revenue'].isna().sum() == 0,
    'No negative revenue':   (df_merged['revenue'] >= 0).all(),
    'No null dates':         df_merged['date'].isna().sum() == 0,
    'No null customer_id':   df_merged['customer_id'].isna().sum() == 0,
    'All quantities > 0':    (df_merged['quantity'] > 0).all(),
}

all_passed = True
for check_name, result in checks.items():
    status = "PASS" if result else "FAIL"
    log.info(f"  [{status}] {check_name}")
    if not result:
        all_passed = False

log.info(f"  Quality Gate: {'ALL PASSED' if all_passed else 'SOME FAILED'}")
if not all_passed:
    log.error("  Quality Gate FAILED on clean data — aborting before load.")
    sys.exit(1)

# ─────────────────────────────────────────
# STEP 6: LOAD — Save to SQLite Database
# ─────────────────────────────────────────
log.info("\nLOAD — Writing to SQLite database...")

DB_PATH = 'sales_analytics.db'
if os.path.exists(DB_PATH):
    os.remove(DB_PATH)

conn = sqlite3.connect(DB_PATH)

# Write main fact table
df_merged.to_sql('sales_fact', conn, if_exists='replace', index=False)
log.info(f"  Table 'sales_fact'     : {len(df_merged)} rows loaded")

# Write quarantined rows (empty table with same schema when there are none)
df_rejects.to_sql('sales_rejects', conn, if_exists='replace', index=False)
log.info(f"  Table 'sales_rejects'  : {len(df_rejects)} rows loaded")

# Write aggregated summary tables
monthly_summary = (df_merged.groupby('month')
                   .agg(total_revenue=('revenue', 'sum'),
                        num_transactions=('sale_id', 'count'),
                        avg_deal_size=('revenue', 'mean'))
                   .reset_index())
monthly_summary.to_sql('monthly_summary', conn, if_exists='replace', index=False)
log.info(f"  Table 'monthly_summary': {len(monthly_summary)} rows loaded")

region_summary = (df_merged.groupby('region')
                  .agg(total_revenue=('revenue', 'sum'),
                       num_transactions=('sale_id', 'count'))
                  .reset_index())
region_summary.to_sql('region_summary', conn, if_exists='replace', index=False)
log.info(f"  Table 'region_summary' : {len(region_summary)} rows loaded")

conn.close()
log.info(f"  Database saved → {DB_PATH}")

# ─────────────────────────────────────────
# STEP 7: REPORT — Analytics & Charts
# ─────────────────────────────────────────
log.info("\nREPORT — Generating analytics charts...")

fig, axes = plt.subplots(2, 3, figsize=(15, 9))
fig.suptitle('Sales Analytics Report 2024', fontsize=14, fontweight='bold')

# 1. Monthly Revenue
monthly_summary_sorted = monthly_summary.sort_values('month')
axes[0, 0].plot(monthly_summary_sorted['month'],
                monthly_summary_sorted['total_revenue'] / 1000,
                marker='o', color='#2196F3', linewidth=2)
axes[0, 0].set_title('Monthly Revenue ($ thousands)')
axes[0, 0].tick_params(axis='x', rotation=45)
axes[0, 0].set_ylabel('Revenue ($K)')

# 2. Revenue by Region
axes[0, 1].bar(region_summary['region'], region_summary['total_revenue'] / 1000,
               color=['#4CAF50', '#FF5722', '#2196F3', '#9C27B0', '#FF9800'])
axes[0, 1].set_title('Revenue by Region ($K)')
axes[0, 1].set_ylabel('Revenue ($K)')

# 3. Revenue by Product
prod_rev = df_merged.groupby('product')['revenue'].sum().sort_values(ascending=True)
axes[0, 2].barh(prod_rev.index, prod_rev.values / 1000, color='#3F51B5')
axes[0, 2].set_title('Revenue by Product ($K)')
axes[0, 2].set_xlabel('Revenue ($K)')

# 4. Revenue by Quarter
q_rev = df_merged.groupby('quarter')['revenue'].sum()
axes[1, 0].bar(q_rev.index, q_rev.values / 1000,
               color=['#E91E63', '#00BCD4', '#FF9800', '#8BC34A'])
axes[1, 0].set_title('Revenue by Quarter ($K)')
axes[1, 0].set_ylabel('Revenue ($K)')

# 5. Customer Tier Distribution
tier_counts = df_merged['tier'].value_counts()
axes[1, 1].pie(tier_counts.values, labels=tier_counts.index,
               autopct='%1.0f%%', colors=['#FFD700', '#C0C0C0', '#CD7F32'])
axes[1, 1].set_title('Sales by Customer Tier')

# 6. Top 5 Sales Reps
rep_rev = df_merged.groupby('sales_rep')['revenue'].sum().nlargest(5)
axes[1, 2].bar(rep_rev.index, rep_rev.values / 1000, color='#00BCD4')
axes[1, 2].set_title('Top 5 Sales Reps ($K)')
axes[1, 2].set_ylabel('Revenue ($K)')

plt.tight_layout()
plt.savefig('sales_report.png', dpi=120, bbox_inches='tight')
plt.close()
log.info("  Sales report saved → sales_report.png")

# ─────────────────────────────────────────
# FINAL SUMMARY
# ─────────────────────────────────────────
log.info("\n" + "=" * 60)
log.info("  PIPELINE SUMMARY")
log.info("=" * 60)
log.info(f"  Rows extracted  : {raw_count}")
log.info(f"  Rows after clean: {cleaned_count}")
log.info(f"  Total Revenue   : ${df_merged['revenue'].sum():,.0f}")
log.info(f"  Top Region      : {region_summary.nlargest(1,'total_revenue')['region'].values[0]}")
log.info(f"  Top Product     : {df_merged.groupby('product')['revenue'].sum().idxmax()}")
log.info(f"  Rows rejected   : {reject_count} ({reject_rate:.1%}, max allowed {MAX_REJECT_RATE:.1%})")
log.info(f"  Database tables : sales_fact, sales_rejects, monthly_summary, region_summary")
log.info("  Output files    : sales_report.png | sales_analytics.db | pipeline.log" +
         (" | rejected_rows.csv" if reject_count else ""))
status = "SUCCESS_WITH_WARNINGS" if reject_count else "SUCCESS"
log.info(f"  Status          : {status}")
log.info("=" * 60)

if reject_rate > MAX_REJECT_RATE:
    log.error(f"Reject rate {reject_rate:.1%} exceeds MAX_REJECT_RATE {MAX_REJECT_RATE:.1%} — failing run.")
    sys.exit(1)

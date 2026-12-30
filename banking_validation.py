# Databricks notebook source
tables = [
    "bronze_customers", "bronze_loans", "bronze_repayments", "bronze_collections",
    "silver_customers", "silver_loans", "silver_repayments", "silver_collections",
    "silver_customers_rejected", "silver_loans_rejected",
    "silver_repayments_rejected", "silver_collections_rejected",
    "gold_portfolio_summary", "gold_repayment_performance",
    "gold_overdue_aging", "gold_collection_performance",
]

counts = {}
for table_name in tables:
    counts[table_name] = spark.table(f"banking.default.{table_name}").count()
    print(f"{table_name:35s} Rows: {counts[table_name]}")

# Reconciliation: Bronze must equal Valid + Rejected
failed = False

for source in ["customers", "loans", "repayments", "collections"]:
    bronze = counts[f"bronze_{source}"]
    total = counts[f"silver_{source}"] + counts[f"silver_{source}_rejected"]
    status = "OK" if bronze == total else "MISMATCH"
    if bronze != total:
        failed = True
    print(f"{source:12s} bronze={bronze} valid+rejected={total} -> {status}")

if failed:
    raise Exception("Reconciliation failed: Bronze != Valid + Rejected")
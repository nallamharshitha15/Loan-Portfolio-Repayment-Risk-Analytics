# Loan Portfolio & Repayment Risk Analytics

An end-to-end data engineering project on **Databricks** using the **Medallion architecture** (Bronze, Silver, Gold), a **Lakeflow Spark Declarative Pipeline**, a **Databricks Workflow** and an **AI/BI Dashboard**.

## Business problem

A retail bank lends through three branches (Hyderabad, Kolkata, Ahmedabad) in five loan types (home, personal, auto, education, business). Customers, loans, monthly EMI repayments and collection follow-ups sit in four separate CSV files. Risk managers combined them by hand, so they could not see:

- which loans have overdue EMIs, for how long, and how much money is stuck
- which branches and loan types carry the most overdue amount
- whether collection contacts lead to payments, and which agents perform best

The files also contain deliberate data-quality problems: duplicate IDs, missing identifiers, invalid dates, impossible amounts, and repayment statuses that do not match dates and amounts.

## Architecture


```
4 CSV files -> Bronze (raw) -> Silver (validated: valid + rejected) -> Gold (analytics)
            -> Lakeflow SDP pipeline -> Databricks Workflow -> AI/BI Dashboard
```

| Layer | Purpose | Tables |
|---|---|---|
| Bronze | Raw copy via Auto Loader, all columns kept as strings, plus `ingestion_timestamp` and `source_file_name` | 4 |
| Silver | Trim, standardize, safe type casts, duplicate detection, validation rules with reason codes; each source split into validated, valid and rejected | 12 |
| Gold | Business metrics for reporting | 4 |

**Gold tables:** `gold_portfolio_summary`, `gold_repayment_performance`, `gold_overdue_aging`, `gold_collection_performance`

## Tech stack

Databricks (Free Edition), PySpark, Delta Lake, Auto Loader, Lakeflow Spark Declarative Pipelines, Databricks Workflows, AI/BI Dashboards, SQL


## Repository structure

```
.
├── README.md
├── loan_pipeline.py          # Bronze, Silver and Gold pipeline definitions
├── banking_validation.py     # Post-pipeline row-count and reconciliation check
└── screenshots/              # Pipeline graph, workflow run, dashboard pages
```

## How to run

1. Create the objects in a SQL cell:
   ```sql
   CREATE CATALOG IF NOT EXISTS banking;

   CREATE SCHEMA  IF NOT EXISTS banking.default;
   CREATE SCHEMA  IF NOT EXISTS banking.banking_schema;
   CREATE VOLUME  IF NOT EXISTS banking.banking_schema.landing;
   ```
2. Upload `customers.csv`, `loans.csv`, `repayments.csv` and `collections.csv` to `/Volumes/banking/banking_schema/landing/`. (The dataset was provided with the course and is not included in this repository.)
3. Create a pipeline named `Loan Portfolio & Repayment Risk Analytics` (Python, catalog `banking`, schema `default`) and add `loan_pipeline.py` as its source. Run it in triggered mode.
4. Create a job `banking_analytics_workflow` with two tasks: the pipeline, then the `banking_validation` notebook (runs only if the pipeline succeeds).
5. Build the dashboard on the four Gold tables.

## Data quality results

| Source | Bronze | Valid | Rejected |
|---|---|---|---|
| customers | 610 | 568 | 42 |
| loans | 685 | 640 | 45 |
| repayments | 4,241 | 4,162 | 79 |

| collections | 507 | 479 | 28 |

For every source, **Bronze = Valid + Rejected**. The workflow's validation task checks this automatically and fails the job if it breaks. Every occurrence of a duplicated key is rejected, and each rejected row lists all failed rules in `validation_reason`.

## Key metrics and findings

- 640 valid loans, about Rs 82.76 crore disbursed (601 active, 13 closed, 26 defaulted)
- 4,162 EMIs due: on-time rate **73.62%**, collection efficiency **86.59%**
- Rs 1.81 crore overdue across 254 loans; about **76.5%** of it is more than 90 days past due
- Kolkata business loans are the riskiest branch and loan-type combination
- Most overdue money comes from MEDIUM and HIGH credit-band customers, so credit score alone did not predict overdue risk
- Only **23.38%** of collection contacts end in payment, and agent results vary widely

## Dashboard

Three pages built on the Gold tables:


1. **Portfolio Overview:** total loans, amount disbursed, active and defaulted loans, trend by month, loan type, branch
2. **Repayment Performance:** EMIs due, on-time rate, collection efficiency, outstanding amount by month, branch and loan type
3. **Overdue Risk and Collections:** overdue by aging bucket, branch, loan type and credit band; collection outcomes by agent

Filters: branch, loan type, aging bucket, credit band, agent.

## Design notes

- Percentages in the dashboard are **recalculated from summed counts**, never averaged, because averaging row-level percentages gives wrong overall rates.
- Overdue age is measured at a fixed report date of **30 June 2026**, the last day covered by the data.
- EMIs whose loan record was rejected in Silver are kept and labelled `UNKNOWN` for branch and loan type so totals stay correct.
- Days past due is measured from the loan's oldest unpaid EMI.

## Screenshots


![Pipeline graph](screenshots/01_pipeline_graph.png)
![Workflow run](screenshots/02_workflow_run.png)
![Portfolio Overview](screenshots/05_dashboard_portfolio.png)
![Repayment Performance](screenshots/06_dashboard_repayment.png)
![Overdue Risk and Collections](screenshots/07_dashboard_overdue.png)

## Notes

The data is synthetic and contains no real customer information.
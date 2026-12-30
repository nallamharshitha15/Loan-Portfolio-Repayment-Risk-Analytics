# Loan Portfolio & Repayment Risk Analytics
# Lakeflow Spark Declarative Pipeline: Bronze -> Silver -> Gold
# Catalog: banking | Schema: default | Source: /Volumes/banking/banking_schema/landing/

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

SOURCE_PATH = "/Volumes/banking/banking_schema/landing/"
REPORT_DATE = "2026-06-30"  # last day covered by the data; change when loading newer data


# =====================================================================
# BRONZE: raw ingestion with Auto Loader (all columns kept as strings)
# =====================================================================
def read_csv(file_name):
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("pathGlobFilter", file_name)
        .load(SOURCE_PATH)
    )


def add_bronze_metadata(df):
    return (
        df
        .withColumn("ingestion_timestamp", F.current_timestamp())
        .withColumn("source_file_name", F.col("_metadata.file_path"))
    )


@dp.table(name="bronze_customers")
def bronze_customers():
    return add_bronze_metadata(read_csv("customers.csv"))


@dp.table(name="bronze_loans")
def bronze_loans():
    return add_bronze_metadata(read_csv("loans.csv"))


@dp.table(name="bronze_repayments")
def bronze_repayments():
    return add_bronze_metadata(read_csv("repayments.csv"))


@dp.table(name="bronze_collections")
def bronze_collections():
    return add_bronze_metadata(read_csv("collections.csv"))


# =====================================================================
# SILVER: helper functions
# =====================================================================
def clean_text(df, columns):
    for column_name in columns:
        df = df.withColumn(column_name, F.trim(F.col(column_name)))
    return df


def to_date_safe(df, column_name, date_format):
    return df.withColumn(
        column_name,
        F.expr(f"try_to_timestamp({column_name}, '{date_format}')").cast("date")
    )


def to_number_safe(df, column_name, data_type):
    return df.withColumn(
        column_name,
        F.expr(f"try_cast({column_name} AS {data_type})")
    )


def add_validation(df, rules):
    # Each rule is (passing_condition, reason_code). A rule that is false or null adds its code.
    rejection_reasons = [
        F.when(~F.coalesce(condition, F.lit(False)), F.lit(reason))
        for condition, reason in rules
    ]
    return (
        df
        .withColumn("validation_reason", F.concat_ws("; ", *rejection_reasons))
        .withColumn(
            "record_status",
            F.when(F.col("validation_reason") == "", F.lit("VALID"))
             .otherwise(F.lit("REJECTED"))
        )
    )


def add_duplicate_rule(df, key_column):
    return df.withColumn(
        "duplicate_count",
        F.count("*").over(Window.partitionBy(key_column))
    )


def add_rejection_metadata(df):
    return df.withColumn("rejected_timestamp", F.current_timestamp())


# =====================================================================
# SILVER: customers
# =====================================================================
@dp.materialized_view(name="silver_customers_validated")
def silver_customers_validated():
    df = spark.read.table("bronze_customers")
    df = clean_text(df, ["customer_id", "customer_name", "gender", "city", "employment_type"])
    df = (
        df
        .withColumn("customer_name", F.initcap("customer_name"))
        .withColumn("gender", F.upper("gender"))
        .withColumn("city", F.initcap("city"))
        .withColumn("employment_type", F.upper("employment_type"))
    )
    df = to_date_safe(df, "date_of_birth", "yyyy-MM-dd")
    df = to_date_safe(df, "registration_date", "yyyy-MM-dd")
    df = to_number_safe(df, "monthly_income", "double")
    df = to_number_safe(df, "credit_score", "int")
    df = add_duplicate_rule(df, "customer_id")

    rules = [
        (F.col("customer_id").isNotNull() & (F.col("customer_id") != ""), "MISSING_CUSTOMER_ID"),
        (F.col("customer_name").isNotNull() & (F.col("customer_name") != ""), "MISSING_CUSTOMER_NAME"),
        (F.col("gender").isin("MALE", "FEMALE", "OTHER"), "INVALID_GENDER"),
        (F.col("date_of_birth").isNotNull() & (F.col("date_of_birth") <= F.current_date()), "INVALID_DATE_OF_BIRTH"),
        (F.col("employment_type").isin("SALARIED", "SELF_EMPLOYED", "BUSINESS", "RETIRED"), "INVALID_EMPLOYMENT_TYPE"),
        (F.col("monthly_income").isNotNull() & (F.col("monthly_income") >= 0), "INVALID_MONTHLY_INCOME"),
        (F.col("credit_score").between(300, 900), "INVALID_CREDIT_SCORE"),
        (F.col("registration_date").isNotNull(), "INVALID_REGISTRATION_DATE"),
        (F.col("duplicate_count") == 1, "DUPLICATE_CUSTOMER_ID"),
    ]
    return add_validation(df, rules)


@dp.materialized_view(name="silver_customers")
def silver_customers():
    return (
        spark.read.table("silver_customers_validated")
        .filter(F.col("record_status") == "VALID")
        .drop("record_status", "validation_reason", "duplicate_count")
    )


@dp.materialized_view(name="silver_customers_rejected")
def silver_customers_rejected():
    df = spark.read.table("silver_customers_validated").filter(F.col("record_status") == "REJECTED")
    return add_rejection_metadata(df)


# =====================================================================
# SILVER: loans
# =====================================================================
@dp.materialized_view(name="silver_loans_validated")
def silver_loans_validated():
    df = spark.read.table("bronze_loans")
    df = clean_text(df, ["loan_id", "customer_id", "branch_id", "branch_name", "loan_type", "loan_status"])
    df = (
        df
        .withColumn("branch_name", F.initcap("branch_name"))
        .withColumn("loan_type", F.upper("loan_type"))
        .withColumn("loan_status", F.upper("loan_status"))
    )
    df = to_date_safe(df, "disbursement_date", "yyyy-MM-dd")
    for column_name in ["loan_amount", "interest_rate", "emi_amount"]:
        df = to_number_safe(df, column_name, "double")
    df = to_number_safe(df, "tenure_months", "int")
    df = add_duplicate_rule(df, "loan_id")

    rules = [
        (F.col("loan_id").isNotNull() & (F.col("loan_id") != ""), "MISSING_LOAN_ID"),
        (F.col("customer_id").isNotNull() & (F.col("customer_id") != ""), "MISSING_CUSTOMER_ID"),
        (F.col("branch_id").isNotNull() & (F.col("branch_id") != ""), "MISSING_BRANCH_ID"),
        (F.col("loan_type").isin("HOME", "PERSONAL", "AUTO", "EDUCATION", "BUSINESS"), "INVALID_LOAN_TYPE"),
        (F.col("loan_amount").isNotNull() & (F.col("loan_amount") > 0), "INVALID_LOAN_AMOUNT"),
        (F.col("interest_rate").between(1, 40), "INVALID_INTEREST_RATE"),
        (F.col("tenure_months").isNotNull() & (F.col("tenure_months") > 0), "INVALID_TENURE"),
        (F.col("emi_amount").isNotNull() & (F.col("emi_amount") > 0), "INVALID_EMI_AMOUNT"),
        (F.col("disbursement_date").isNotNull(), "INVALID_DISBURSEMENT_DATE"),
        (F.col("loan_status").isin("ACTIVE", "CLOSED", "DEFAULTED"), "INVALID_LOAN_STATUS"),
        (F.col("duplicate_count") == 1, "DUPLICATE_LOAN_ID"),
    ]
    return add_validation(df, rules)


@dp.materialized_view(name="silver_loans")
def silver_loans():
    return (
        spark.read.table("silver_loans_validated")
        .filter(F.col("record_status") == "VALID")
        .drop("record_status", "validation_reason", "duplicate_count")
    )


@dp.materialized_view(name="silver_loans_rejected")
def silver_loans_rejected():
    df = spark.read.table("silver_loans_validated").filter(F.col("record_status") == "REJECTED")
    return add_rejection_metadata(df)


# =====================================================================
# SILVER: repayments
# =====================================================================
@dp.materialized_view(name="silver_repayments_validated")
def silver_repayments_validated():
    df = spark.read.table("bronze_repayments")
    df = clean_text(df, ["repayment_id", "loan_id", "payment_mode", "repayment_status"])
    df = (
        df
        .withColumn("payment_mode", F.upper("payment_mode"))
        .withColumn("repayment_status", F.upper("repayment_status"))
    )
    df = to_date_safe(df, "due_date", "yyyy-MM-dd")
    df = to_date_safe(df, "payment_date", "yyyy-MM-dd")
    df = to_number_safe(df, "emi_number", "int")
    for column_name in ["emi_amount", "amount_paid"]:
        df = to_number_safe(df, column_name, "double")
    df = add_duplicate_rule(df, "repayment_id")

    # The status must agree with the dates and amounts
    status_matches = (
        (
            (F.col("repayment_status") == "PAID") &
            F.col("payment_date").isNotNull() &
            (F.col("payment_date") <= F.col("due_date")) &
            (F.col("amount_paid") == F.col("emi_amount"))
        ) | (
            (F.col("repayment_status") == "LATE") &
            F.col("payment_date").isNotNull() &
            (F.col("payment_date") > F.col("due_date")) &
            (F.col("amount_paid") == F.col("emi_amount"))
        ) | (
            (F.col("repayment_status") == "PARTIAL") &
            F.col("payment_date").isNotNull() &
            (F.col("amount_paid") > 0) &
            (F.col("amount_paid") < F.col("emi_amount"))
        ) | (
            (F.col("repayment_status") == "OVERDUE") &
            F.col("payment_date").isNull() &
            (F.col("amount_paid") == 0)
        )
    )

    rules = [
        (F.col("repayment_id").isNotNull() & (F.col("repayment_id") != ""), "MISSING_REPAYMENT_ID"),
        (F.col("loan_id").isNotNull() & (F.col("loan_id") != ""), "MISSING_LOAN_ID"),
        (F.col("emi_number").isNotNull() & (F.col("emi_number") > 0), "INVALID_EMI_NUMBER"),
        (F.col("due_date").isNotNull(), "INVALID_DUE_DATE"),
        (F.col("emi_amount").isNotNull() & (F.col("emi_amount") > 0), "INVALID_EMI_AMOUNT"),
        (F.col("amount_paid").isNotNull() & (F.col("amount_paid") >= 0), "INVALID_PAID_AMOUNT"),
        (F.col("amount_paid") <= F.col("emi_amount"), "AMOUNT_EXCEEDS_EMI"),
        (F.col("repayment_status").isin("PAID", "LATE", "PARTIAL", "OVERDUE"), "INVALID_REPAYMENT_STATUS"),
        (status_matches, "REPAYMENT_STATUS_MISMATCH"),
        (F.col("duplicate_count") == 1, "DUPLICATE_REPAYMENT_ID"),
    ]
    return add_validation(df, rules)


@dp.materialized_view(name="silver_repayments")
def silver_repayments():
    return (
        spark.read.table("silver_repayments_validated")
        .filter(F.col("record_status") == "VALID")
        .drop("record_status", "validation_reason", "duplicate_count")
    )


@dp.materialized_view(name="silver_repayments_rejected")
def silver_repayments_rejected():
    df = spark.read.table("silver_repayments_validated").filter(F.col("record_status") == "REJECTED")
    return add_rejection_metadata(df)


# =====================================================================
# SILVER: collections
# =====================================================================
@dp.materialized_view(name="silver_collections_validated")
def silver_collections_validated():
    df = spark.read.table("bronze_collections")
    df = clean_text(df, ["collection_id", "loan_id", "contact_channel", "agent_id", "contact_outcome"])
    df = (
        df
        .withColumn("contact_channel", F.upper("contact_channel"))
        .withColumn("agent_id", F.upper("agent_id"))
        .withColumn("contact_outcome", F.upper("contact_outcome"))
    )
    df = to_date_safe(df, "contact_date", "yyyy-MM-dd")
    df = add_duplicate_rule(df, "collection_id")

    rules = [
        (F.col("collection_id").isNotNull() & (F.col("collection_id") != ""), "MISSING_COLLECTION_ID"),
        (F.col("loan_id").isNotNull() & (F.col("loan_id") != ""), "MISSING_LOAN_ID"),
        (F.col("contact_date").isNotNull() & (F.col("contact_date") <= F.current_date()), "INVALID_CONTACT_DATE"),
        (F.col("contact_channel").isin("CALL", "SMS", "EMAIL", "VISIT"), "INVALID_CONTACT_CHANNEL"),
        (F.col("agent_id").isNotNull() & (F.col("agent_id") != ""), "MISSING_AGENT_ID"),
        (F.col("contact_outcome").isin("PAID", "PROMISE_TO_PAY", "NO_RESPONSE", "DISPUTE", "WRONG_NUMBER"), "INVALID_CONTACT_OUTCOME"),
        (F.col("duplicate_count") == 1, "DUPLICATE_COLLECTION_ID"),
    ]
    return add_validation(df, rules)


@dp.materialized_view(name="silver_collections")
def silver_collections():
    return (
        spark.read.table("silver_collections_validated")
        .filter(F.col("record_status") == "VALID")
        .drop("record_status", "validation_reason", "duplicate_count")
    )


@dp.materialized_view(name="silver_collections_rejected")
def silver_collections_rejected():
    df = spark.read.table("silver_collections_validated").filter(F.col("record_status") == "REJECTED")
    return add_rejection_metadata(df)


# =====================================================================
# GOLD: portfolio summary
# =====================================================================
@dp.materialized_view(name="gold_portfolio_summary")
def gold_portfolio_summary():
    df = spark.read.table("silver_loans")
    df = df.withColumn("disbursement_month", F.trunc("disbursement_date", "month"))

    return (
        df
        .groupBy("disbursement_month", "branch_id", "branch_name", "loan_type")
        .agg(
            F.count("loan_id").alias("total_loans"),
            F.round(F.sum("loan_amount"), 2).alias("total_disbursed_amount"),
            F.round(F.sum("emi_amount"), 2).alias("total_monthly_emi"),
            F.round(F.avg("interest_rate"), 2).alias("avg_interest_rate"),
            F.sum(F.when(F.col("loan_status") == "ACTIVE", 1).otherwise(0)).alias("active_loans"),
            F.sum(F.when(F.col("loan_status") == "CLOSED", 1).otherwise(0)).alias("closed_loans"),
            F.sum(F.when(F.col("loan_status") == "DEFAULTED", 1).otherwise(0)).alias("defaulted_loans"),
        )
    )


# =====================================================================
# GOLD: repayment performance
# =====================================================================
@dp.materialized_view(name="gold_repayment_performance")
def gold_repayment_performance():
    repayments = spark.read.table("silver_repayments")
    loans = spark.read.table("silver_loans")

    df = repayments.join(
        loans.select("loan_id", "branch_id", "branch_name", "loan_type"),
        on="loan_id",
        how="left"
    )

    # EMIs whose loan was rejected in Silver are kept and labelled UNKNOWN
    df = (
        df
        .withColumn("due_month", F.trunc("due_date", "month"))
        .withColumn("branch_id", F.coalesce(F.col("branch_id"), F.lit("UNKNOWN")))
        .withColumn("branch_name", F.coalesce(F.col("branch_name"), F.lit("Unknown")))
        .withColumn("loan_type", F.coalesce(F.col("loan_type"), F.lit("UNKNOWN")))
    )

    return (
        df
        .groupBy("due_month", "branch_id", "branch_name", "loan_type")
        .agg(
            F.count("repayment_id").alias("emis_due"),
            F.sum(F.when(F.col("repayment_status") == "PAID", 1).otherwise(0)).alias("paid_on_time"),
            F.sum(F.when(F.col("repayment_status") == "LATE", 1).otherwise(0)).alias("paid_late"),
            F.sum(F.when(F.col("repayment_status") == "PARTIAL", 1).otherwise(0)).alias("partially_paid"),
            F.sum(F.when(F.col("repayment_status") == "OVERDUE", 1).otherwise(0)).alias("overdue_emis"),
            F.round(F.sum("emi_amount"), 2).alias("total_emi_due"),
            F.round(F.sum("amount_paid"), 2).alias("total_collected"),
        )
        .withColumn(
            "total_outstanding",
            F.round(F.col("total_emi_due") - F.col("total_collected"), 2)
        )
        .withColumn(
            "on_time_rate_percentage",
            F.when(
                F.col("emis_due") > 0,
                F.round(F.col("paid_on_time") / F.col("emis_due") * 100, 2)
            ).otherwise(0)
        )
        .withColumn(
            "collection_efficiency_percentage",
            F.when(
                F.col("total_emi_due") > 0,
                F.round(F.col("total_collected") / F.col("total_emi_due") * 100, 2)
            ).otherwise(0)
        )
    )


# =====================================================================
# GOLD: overdue aging
# =====================================================================
@dp.materialized_view(name="gold_overdue_aging")
def gold_overdue_aging():
    repayments = spark.read.table("silver_repayments")
    loans = spark.read.table("silver_loans")
    customers = spark.read.table("silver_customers")

    # Step 1: unpaid EMIs (OVERDUE or PARTIAL), one row per loan
    unpaid = (
        repayments
        .filter(F.col("repayment_status").isin("OVERDUE", "PARTIAL"))
        .withColumn(
            "outstanding_amount",
            F.round(F.col("emi_amount") - F.col("amount_paid"), 2)
        )
    )

    loan_level = (
        unpaid
        .groupBy("loan_id")
        .agg(
            F.count("repayment_id").alias("overdue_emis"),
            F.round(F.sum("outstanding_amount"), 2).alias("overdue_amount"),
            F.min("due_date").alias("oldest_due_date"),
        )
        .withColumn(
            "days_past_due",
            F.datediff(F.lit(REPORT_DATE).cast("date"), F.col("oldest_due_date"))
        )
        .withColumn(
            "aging_bucket",
            F.when(F.col("days_past_due") <= 30, "DPD_0_30")
             .when(F.col("days_past_due") <= 60, "DPD_31_60")
             .when(F.col("days_past_due") <= 90, "DPD_61_90")
             .otherwise("DPD_90_PLUS")
        )
    )

    # Step 2: add branch, loan type and credit band, then group by bucket
    df = (
        loan_level
        .join(
            loans.select("loan_id", "customer_id", "branch_id", "branch_name", "loan_type"),
            on="loan_id",
            how="left"
        )
        .join(
            customers.select("customer_id", "credit_score"),
            on="customer_id",
            how="left"
        )
        .withColumn("branch_id", F.coalesce(F.col("branch_id"), F.lit("UNKNOWN")))
        .withColumn("branch_name", F.coalesce(F.col("branch_name"), F.lit("Unknown")))
        .withColumn("loan_type", F.coalesce(F.col("loan_type"), F.lit("UNKNOWN")))
        .withColumn(
            "credit_band",
            F.when(F.col("credit_score").isNull(), "UNKNOWN")
             .when(F.col("credit_score") < 600, "LOW")
             .when(F.col("credit_score") < 700, "MEDIUM")
             .otherwise("HIGH")
        )
    )

    return (
        df
        .groupBy("branch_id", "branch_name", "loan_type", "credit_band", "aging_bucket")
        .agg(
            F.count("loan_id").alias("overdue_loans"),
            F.sum("overdue_emis").alias("overdue_emis"),
            F.round(F.sum("overdue_amount"), 2).alias("overdue_amount"),
        )
        .withColumn("report_date", F.lit(REPORT_DATE).cast("date"))
    )


# =====================================================================
# GOLD: collection performance
# =====================================================================
@dp.materialized_view(name="gold_collection_performance")
def gold_collection_performance():
    collections = spark.read.table("silver_collections")
    loans = spark.read.table("silver_loans")

    df = collections.join(
        loans.select("loan_id", "branch_id", "branch_name"),
        on="loan_id",
        how="left"
    )

    df = (
        df
        .withColumn("branch_id", F.coalesce(F.col("branch_id"), F.lit("UNKNOWN")))
        .withColumn("branch_name", F.coalesce(F.col("branch_name"), F.lit("Unknown")))
    )

    outcome = F.col("contact_outcome")

    return (
        df
        .groupBy("agent_id", "branch_id", "branch_name")
        .agg(
            F.count("collection_id").alias("total_contacts"),
            F.countDistinct("loan_id").alias("loans_contacted"),
            F.sum(F.when(outcome == "PAID", 1).otherwise(0)).alias("paid_outcomes"),
            F.sum(F.when(outcome == "PROMISE_TO_PAY", 1).otherwise(0)).alias("promise_to_pay_outcomes"),
            F.sum(F.when(outcome == "NO_RESPONSE", 1).otherwise(0)).alias("no_response_outcomes"),
            F.sum(F.when(outcome == "DISPUTE", 1).otherwise(0)).alias("dispute_outcomes"),
            F.sum(F.when(outcome == "WRONG_NUMBER", 1).otherwise(0)).alias("wrong_number_outcomes"),
        )
        .withColumn(
            "resolution_rate_percentage",
            F.when(
                F.col("total_contacts") > 0,
                F.round(F.col("paid_outcomes") / F.col("total_contacts") * 100, 2)
            ).otherwise(0)
        )
        .withColumn(
            "engagement_rate_percentage",
            F.when(
                F.col("total_contacts") > 0,
                F.round(
                    (F.col("paid_outcomes") + F.col("promise_to_pay_outcomes"))
                    / F.col("total_contacts") * 100,
                    2
                )
            ).otherwise(0)
        )
    )
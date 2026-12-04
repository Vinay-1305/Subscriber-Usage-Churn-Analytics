from pyspark import pipelines as dp
from pyspark.sql import functions as F

LANDING_PATH = "/Volumes/telecam/telecom_default/landing"

def read_raw_csv(file_name: str):
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("inferSchema", "false")
        .option("pathGlobFilter", file_name)
        .load(LANDING_PATH)
    )

def add_bronze_metadata(df):
    return (
        df.withColumn("ingestion_timestamp", F.current_timestamp())
          .withColumn("source_file_name", F.col("_metadata.file_path"))
    )

@dp.table(name="bronze_plans")
def bronze_plans():
    return add_bronze_metadata(read_raw_csv("plans.csv"))

@dp.table(name="bronze_subscribers")
def bronze_subscribers():
    return add_bronze_metadata(read_raw_csv("subscribers.csv"))

@dp.table(name="bronze_usage")
def bronze_usage():
    return add_bronze_metadata(read_raw_csv("usage.csv"))

@dp.table(name="bronze_tickets")
def bronze_tickets():
    return add_bronze_metadata(read_raw_csv("tickets.csv"))



from pyspark.sql import Window

# ==============================================================================
# SILVER LAYER: SHARED HELPER FUNCTIONS (Section 7.3)
# ==============================================================================

def clean_text(df, cols):
    for c in cols:
        df = df.withColumn(c, F.trim(F.col(c)))
    return df

def to_date_safe(df, col_name, fmt="yyyy-MM-dd"):
    return df.withColumn(col_name, F.expr(f"try_to_date({col_name}, '{fmt}')"))

def to_timestamp_safe(df, col_name, fmt="yyyy-MM-dd HH:mm:ss"):
    return df.withColumn(col_name, F.expr(f"try_to_timestamp({col_name}, '{fmt}')"))

def to_number_safe(df, col_name, target_type="double"):
    return df.withColumn(col_name, F.expr(f"try_cast({col_name} AS {target_type})"))

def add_duplicate_rule(df, key_col):
    w = Window.partitionBy(key_col)
    return df.withColumn(
        "duplicate_count",
        F.when(F.col(key_col).isNotNull() & (F.col(key_col) != ""), F.count("*").over(w)).otherwise(F.lit(1))
    )

def add_validation(df, rules):
    reason_exprs = [
        F.when(cond, F.lit(code)).otherwise(F.lit(None))
        for cond, code in rules
    ]
    df = df.withColumn("validation_reason", F.concat_ws(";", *reason_exprs))
    df = df.withColumn(
        "record_status",
        F.when(F.col("validation_reason") == "", F.lit("VALID")).otherwise(F.lit("REJECTED"))
    )
    return df.drop("duplicate_count")

def add_rejection_metadata(df):
    return df.withColumn("rejected_timestamp", F.current_timestamp())


# ==============================================================================
# 7.3.1 PLANS SILVER
# ==============================================================================

@dp.materialized_view(name="silver_plans_validated")
def silver_plans_validated():
    df = spark.read.table("bronze_plans")
    df = clean_text(df, ["plan_id", "plan_name", "plan_type", "monthly_fee", "data_limit_gb", "voice_limit_minutes", "contract_months"])
    df = (
        df.withColumn("plan_name", F.initcap(F.col("plan_name")))
          .withColumn("plan_type", F.upper(F.col("plan_type")))
    )
    df = to_number_safe(df, "monthly_fee", "double")
    df = to_number_safe(df, "data_limit_gb", "double")
    df = to_number_safe(df, "voice_limit_minutes", "int")
    df = to_number_safe(df, "contract_months", "int")
    df = add_duplicate_rule(df, "plan_id")

    rules = [
        (F.col("plan_id").isNull() | (F.col("plan_id") == ""), "MISSING_PLAN_ID"),
        (F.col("plan_name").isNull() | (F.col("plan_name") == ""), "MISSING_PLAN_NAME"),
        (F.col("plan_type").isNull() | (~F.col("plan_type").isin("PREPAID", "POSTPAID")), "INVALID_PLAN_TYPE"),
        (F.col("monthly_fee").isNull() | (F.col("monthly_fee") <= 0), "INVALID_MONTHLY_FEE"),
        (F.col("data_limit_gb").isNull() | (F.col("data_limit_gb") <= 0), "INVALID_DATA_LIMIT"),
        (F.col("voice_limit_minutes").isNull() | (F.col("voice_limit_minutes") < 0), "INVALID_VOICE_LIMIT"),
        (F.col("contract_months").isNull() | (F.col("contract_months") < 0), "INVALID_CONTRACT_MONTHS"),
        (F.col("duplicate_count") > 1, "DUPLICATE_PLAN_ID"),
    ]
    return add_validation(df, rules)

@dp.materialized_view(name="silver_plans")
def silver_plans():
    return spark.read.table("silver_plans_validated").filter(F.col("record_status") == "VALID")

@dp.materialized_view(name="silver_plans_rejected")
def silver_plans_rejected():
    return add_rejection_metadata(
        spark.read.table("silver_plans_validated").filter(F.col("record_status") == "REJECTED")
    )


# ==============================================================================
# 7.3.2 SUBSCRIBERS SILVER
# ==============================================================================

@dp.materialized_view(name="silver_subscribers_validated")
def silver_subscribers_validated():
    df = spark.read.table("bronze_subscribers")
    df = clean_text(df, ["subscriber_id", "subscriber_name", "gender", "region", "plan_id", "activation_date", "subscriber_status", "churn_date", "churn_reason"])
    df = (
        df.withColumn("subscriber_name", F.initcap(F.col("subscriber_name")))
          .withColumn("region", F.initcap(F.col("region")))
          .withColumn("gender", F.upper(F.col("gender")))
          .withColumn("subscriber_status", F.upper(F.col("subscriber_status")))
          .withColumn("churn_reason", F.upper(F.col("churn_reason")))
    )
    df = to_date_safe(df, "activation_date")
    df = to_date_safe(df, "churn_date")
    df = add_duplicate_rule(df, "subscriber_id")

    valid_reasons = ["PRICE", "NETWORK_QUALITY", "COMPETITOR_OFFER", "POOR_SERVICE", "RELOCATION"]
    churn_mismatch = (
        F.col("subscriber_status").isNull()
        | (~F.col("subscriber_status").isin("ACTIVE", "CHURNED"))
        | ((F.col("subscriber_status") == "CHURNED") & (F.col("churn_date").isNull() | F.col("activation_date").isNull() | (F.col("churn_date") < F.col("activation_date"))))
        | ((F.col("subscriber_status") == "ACTIVE") & F.col("churn_date").isNotNull())
    )

    rules = [
        (F.col("subscriber_id").isNull() | (F.col("subscriber_id") == ""), "MISSING_SUBSCRIBER_ID"),
        (F.col("subscriber_name").isNull() | (F.col("subscriber_name") == ""), "MISSING_SUBSCRIBER_NAME"),
        (F.col("gender").isNull() | (~F.col("gender").isin("MALE", "FEMALE", "OTHER")), "INVALID_GENDER"),
        (F.col("region").isNull() | (F.col("region") == ""), "MISSING_REGION"),
        (F.col("plan_id").isNull() | (F.col("plan_id") == ""), "MISSING_PLAN_ID"),
        (F.col("activation_date").isNull() | (F.col("activation_date") > F.current_date()), "INVALID_ACTIVATION_DATE"),
        (F.col("subscriber_status").isNull() | (~F.col("subscriber_status").isin("ACTIVE", "CHURNED")), "INVALID_SUBSCRIBER_STATUS"),
        (churn_mismatch, "CHURN_STATUS_MISMATCH"),
        (F.col("churn_reason").isNotNull() & (F.col("churn_reason") != "") & (~F.col("churn_reason").isin(*valid_reasons)), "INVALID_CHURN_REASON"),
        (F.col("duplicate_count") > 1, "DUPLICATE_SUBSCRIBER_ID"),
    ]
    return add_validation(df, rules)

@dp.materialized_view(name="silver_subscribers")
def silver_subscribers():
    return spark.read.table("silver_subscribers_validated").filter(F.col("record_status") == "VALID")

@dp.materialized_view(name="silver_subscribers_rejected")
def silver_subscribers_rejected():
    return add_rejection_metadata(
        spark.read.table("silver_subscribers_validated").filter(F.col("record_status") == "REJECTED")
    )


# ==============================================================================
# 7.3.3 USAGE SILVER
# ==============================================================================

@dp.materialized_view(name="silver_usage_validated")
def silver_usage_validated():
    df = spark.read.table("bronze_usage")
    df = clean_text(df, ["usage_id", "subscriber_id", "usage_month", "data_used_gb", "voice_minutes", "sms_count", "dropped_calls", "bill_amount"])
    df = to_date_safe(df, "usage_month")
    df = to_number_safe(df, "data_used_gb", "double")
    df = to_number_safe(df, "voice_minutes", "int")
    df = to_number_safe(df, "sms_count", "int")
    df = to_number_safe(df, "dropped_calls", "int")
    df = to_number_safe(df, "bill_amount", "double")
    df = add_duplicate_rule(df, "usage_id")

    rules = [
        (F.col("usage_id").isNull() | (F.col("usage_id") == ""), "MISSING_USAGE_ID"),
        (F.col("subscriber_id").isNull() | (F.col("subscriber_id") == ""), "MISSING_SUBSCRIBER_ID"),
        (F.col("usage_month").isNull(), "INVALID_USAGE_MONTH"),
        (F.col("data_used_gb").isNull() | (F.col("data_used_gb") < 0), "INVALID_DATA_USED"),
        (F.col("voice_minutes").isNull() | (F.col("voice_minutes") < 0), "INVALID_VOICE_MINUTES"),
        (F.col("sms_count").isNull() | (F.col("sms_count") < 0), "INVALID_SMS_COUNT"),
        (F.col("dropped_calls").isNull() | (F.col("dropped_calls") < 0), "INVALID_DROPPED_CALLS"),
        (F.col("bill_amount").isNull() | (F.col("bill_amount") < 0), "INVALID_BILL_AMOUNT"),
        (F.col("duplicate_count") > 1, "DUPLICATE_USAGE_ID"),
    ]
    return add_validation(df, rules)

@dp.materialized_view(name="silver_usage")
def silver_usage():
    return spark.read.table("silver_usage_validated").filter(F.col("record_status") == "VALID")

@dp.materialized_view(name="silver_usage_rejected")
def silver_usage_rejected():
    return add_rejection_metadata(
        spark.read.table("silver_usage_validated").filter(F.col("record_status") == "REJECTED")
    )


# ==============================================================================
# 7.3.4 TICKETS SILVER
# ==============================================================================

@dp.materialized_view(name="silver_tickets_validated")
def silver_tickets_validated():
    df = spark.read.table("bronze_tickets")
    df = clean_text(df, ["ticket_id", "subscriber_id", "created_date", "category", "priority", "ticket_status", "resolution_hours"])
    df = (
        df.withColumn("category", F.upper(F.col("category")))
          .withColumn("priority", F.upper(F.col("priority")))
          .withColumn("ticket_status", F.upper(F.col("ticket_status")))
    )
    df = to_date_safe(df, "created_date")
    df = to_number_safe(df, "resolution_hours", "double")
    df = add_duplicate_rule(df, "ticket_id")

    ticket_mismatch = (
        F.col("ticket_status").isNull()
        | (~F.col("ticket_status").isin("OPEN", "RESOLVED", "ESCALATED"))
        | ((F.col("ticket_status") == "RESOLVED") & (F.col("resolution_hours").isNull() | (F.col("resolution_hours") < 0)))
        | (F.col("ticket_status").isin("OPEN", "ESCALATED") & F.col("resolution_hours").isNotNull())
    )

    rules = [
        (F.col("ticket_id").isNull() | (F.col("ticket_id") == ""), "MISSING_TICKET_ID"),
        (F.col("subscriber_id").isNull() | (F.col("subscriber_id") == ""), "MISSING_SUBSCRIBER_ID"),
        (F.col("created_date").isNull() | (F.col("created_date") > F.current_date()), "INVALID_CREATED_DATE"),
        (F.col("category").isNull() | (~F.col("category").isin("BILLING", "NETWORK", "DEVICE", "PLAN_CHANGE", "OTHER")), "INVALID_CATEGORY"),
        (F.col("priority").isNull() | (~F.col("priority").isin("LOW", "MEDIUM", "HIGH")), "INVALID_PRIORITY"),
        (F.col("ticket_status").isNull() | (~F.col("ticket_status").isin("OPEN", "RESOLVED", "ESCALATED")), "INVALID_TICKET_STATUS"),
        (ticket_mismatch, "TICKET_STATUS_MISMATCH"),
        (F.col("duplicate_count") > 1, "DUPLICATE_TICKET_ID"),
    ]
    return add_validation(df, rules)

@dp.materialized_view(name="silver_tickets")
def silver_tickets():
    return spark.read.table("silver_tickets_validated").filter(F.col("record_status") == "VALID")

@dp.materialized_view(name="silver_tickets_rejected")
def silver_tickets_rejected():
    return add_rejection_metadata(
        spark.read.table("silver_tickets_validated").filter(F.col("record_status") == "REJECTED")
    )


#Gold Layer Code
# ==============================================================================
# GOLD LAYER: USAGE AND CHURN ANALYTICS (Section 8)
# ==============================================================================

# 8.3 A. Churn Summary
@dp.materialized_view(name="gold_churn_summary")
def gold_churn_summary():
    subs = spark.read.table("silver_subscribers")
    plans = spark.read.table("silver_plans").select("plan_id", "plan_type", "plan_name")

    joined = (
        subs.join(plans, on="plan_id", how="left")
        .withColumn("plan_type", F.coalesce(F.col("plan_type"), F.lit("UNKNOWN")))
        .withColumn("plan_name", F.coalesce(F.col("plan_name"), F.lit("UNKNOWN")))
    )

    agg = joined.groupBy("region", "plan_type", "plan_name").agg(
        F.count("*").alias("total_subscribers"),
        F.sum(F.when(F.col("subscriber_status") == "ACTIVE", 1).otherwise(0)).alias("active_subscribers"),
        F.sum(F.when(F.col("subscriber_status") == "CHURNED", 1).otherwise(0)).alias("churned_subscribers"),
        F.sum(F.when((F.col("subscriber_status") == "CHURNED") & (F.col("churn_reason") == "PRICE"), 1).otherwise(0)).alias("churned_by_price"),
        F.sum(F.when((F.col("subscriber_status") == "CHURNED") & (F.col("churn_reason") == "NETWORK_QUALITY"), 1).otherwise(0)).alias("churned_by_network"),
        F.sum(F.when((F.col("subscriber_status") == "CHURNED") & (F.col("churn_reason") == "COMPETITOR_OFFER"), 1).otherwise(0)).alias("churned_by_competitor"),
        F.sum(F.when((F.col("subscriber_status") == "CHURNED") & (F.col("churn_reason") == "POOR_SERVICE"), 1).otherwise(0)).alias("churned_by_service"),
        F.sum(F.when((F.col("subscriber_status") == "CHURNED") & (F.col("churn_reason") == "RELOCATION"), 1).otherwise(0)).alias("churned_by_relocation"),
    )

    return agg.withColumn(
        "churn_rate_percentage",
        F.when(
            F.col("total_subscribers") > 0,
            F.round((F.col("churned_subscribers") / F.col("total_subscribers")) * 100, 2)
        ).otherwise(F.lit(0.0))
    )


# 8.3 B. Usage Summary
@dp.materialized_view(name="gold_usage_summary")
def gold_usage_summary():
    usage = spark.read.table("silver_usage")
    subs = spark.read.table("silver_subscribers").select("subscriber_id", "region", "plan_id")
    plans = spark.read.table("silver_plans").select("plan_id", "plan_type")

    joined = (
        usage.join(subs, on="subscriber_id", how="left")
        .join(plans, on="plan_id", how="left")
        .withColumn("region", F.coalesce(F.col("region"), F.lit("UNKNOWN")))
        .withColumn("plan_type", F.coalesce(F.col("plan_type"), F.lit("UNKNOWN")))
    )

    agg = joined.groupBy("usage_month", "region", "plan_type").agg(
        F.count("*").alias("usage_subscribers"),
        F.round(F.sum("data_used_gb"), 2).alias("total_data_gb"),
        F.sum("voice_minutes").alias("total_voice_minutes"),
        F.sum("sms_count").alias("total_sms"),
        F.sum("dropped_calls").alias("total_dropped_calls"),
        F.round(F.sum("bill_amount"), 2).alias("total_revenue"),
    )

    return (
        agg.withColumn(
            "avg_revenue_per_subscriber",
            F.when(
                F.col("usage_subscribers") > 0,
                F.round(F.col("total_revenue") / F.col("usage_subscribers"), 2)
            ).otherwise(F.lit(0.0))
        )
        .withColumn(
            "avg_data_gb_per_subscriber",
            F.when(
                F.col("usage_subscribers") > 0,
                F.round(F.col("total_data_gb") / F.col("usage_subscribers"), 2)
            ).otherwise(F.lit(0.0))
        )
    )


# 8.3 C. Ticket Summary
@dp.materialized_view(name="gold_ticket_summary")
def gold_ticket_summary():
    tickets = spark.read.table("silver_tickets").withColumn(
        "created_month", F.trunc(F.col("created_date"), "month")
    )
    subs = spark.read.table("silver_subscribers").select("subscriber_id", "region")

    joined = tickets.join(subs, on="subscriber_id", how="left").withColumn(
        "region", F.coalesce(F.col("region"), F.lit("UNKNOWN"))
    )

    agg = joined.groupBy("created_month", "region", "category").agg(
        F.count("*").alias("total_tickets"),
        F.countDistinct("subscriber_id").alias("subscribers_with_tickets"),
        F.sum(F.when(F.col("ticket_status") == "RESOLVED", 1).otherwise(0)).alias("resolved_tickets"),
        F.sum(F.when(F.col("ticket_status") == "OPEN", 1).otherwise(0)).alias("open_tickets"),
        F.sum(F.when(F.col("ticket_status") == "ESCALATED", 1).otherwise(0)).alias("escalated_tickets"),
        F.sum(F.when(F.col("priority") == "HIGH", 1).otherwise(0)).alias("high_priority_tickets"),
        F.round(F.sum(F.when(F.col("ticket_status") == "RESOLVED", F.col("resolution_hours")).otherwise(0)), 2).alias("total_resolution_hours"),
    )

    return agg.withColumn(
        "avg_resolution_hours",
        F.when(
            F.col("resolved_tickets") > 0,
            F.round(F.col("total_resolution_hours") / F.col("resolved_tickets"), 2)
        ).otherwise(F.lit(0.0))
    )


# 8.3 D. Churn Drivers
@dp.materialized_view(name="gold_churn_drivers")
def gold_churn_drivers():
    subs = spark.read.table("silver_subscribers")
    plans = spark.read.table("silver_plans").select("plan_id", "plan_type")
    usage = spark.read.table("silver_usage")
    tickets = spark.read.table("silver_tickets")

    # Step 1: Per-subscriber aggregations
    usage_per_sub = usage.groupBy("subscriber_id").agg(
        F.avg("dropped_calls").alias("avg_dropped_calls"),
        F.avg("bill_amount").alias("sub_avg_monthly_bill"),
    )

    tickets_per_sub = tickets.groupBy("subscriber_id").agg(
        F.count("*").alias("ticket_count"),
        F.sum(F.when(F.col("ticket_status").isin("OPEN", "ESCALATED"), 1).otherwise(0)).alias("unresolved_tickets"),
    )

    sub_enriched = (
        subs.join(plans, on="plan_id", how="left")
        .join(usage_per_sub, on="subscriber_id", how="left")
        .join(tickets_per_sub, on="subscriber_id", how="left")
        .withColumn("plan_type", F.coalesce(F.col("plan_type"), F.lit("UNKNOWN")))
        .withColumn("ticket_count", F.coalesce(F.col("ticket_count"), F.lit(0)))
        .withColumn("unresolved_tickets", F.coalesce(F.col("unresolved_tickets"), F.lit(0)))
        .withColumn(
            "ticket_band",
            F.when(F.col("ticket_count") == 0, F.lit("NO_TICKETS"))
             .when(F.col("ticket_count") <= 2, F.lit("1_TO_2_TICKETS"))
             .otherwise(F.lit("3_OR_MORE_TICKETS"))
        )
        .withColumn(
            "network_band",
            F.when(F.col("avg_dropped_calls").isNull(), F.lit("NO_USAGE"))
             .when(F.col("avg_dropped_calls") <= 2, F.lit("GOOD"))
             .when(F.col("avg_dropped_calls") <= 4, F.lit("FAIR"))
             .otherwise(F.lit("POOR"))
        )
    )

    # Step 2: Group by plan_type, ticket_band, network_band
    agg = sub_enriched.groupBy("plan_type", "ticket_band", "network_band").agg(
        F.count("*").alias("total_subscribers"),
        F.sum(F.when(F.col("subscriber_status") == "CHURNED", 1).otherwise(0)).alias("churned_subscribers"),
        F.sum("unresolved_tickets").alias("unresolved_tickets"),
        F.round(F.avg("sub_avg_monthly_bill"), 2).alias("avg_monthly_bill"),
    )

    return agg.withColumn(
        "churn_rate_percentage",
        F.when(
            F.col("total_subscribers") > 0,
            F.round((F.col("churned_subscribers") / F.col("total_subscribers")) * 100, 2)
        ).otherwise(F.lit(0.0))
    )
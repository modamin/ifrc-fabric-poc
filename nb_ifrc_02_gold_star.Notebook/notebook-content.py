# Fabric notebook source

# METADATA ********************

# META {
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "8725c070-5cef-44be-b07b-930430f27ce3",
# META       "default_lakehouse_name": "lh_ifrc",
# META       "default_lakehouse_workspace_id": "9052866f-5d3d-46ce-8aa5-caf39ca05c02",
# META       "known_lakehouses": [
# META         {
# META           "id": "8725c070-5cef-44be-b07b-930430f27ce3"
# META         }
# META       ]
# META     }
# META   }
# META }

# MARKDOWN ********************

# # IFRC PoC - 02 Gold return star (`gold` schema)
# 
# Builds the **dimensional model of the return** (Kimball star). Grain of the fact: one
# counterparty on one submission. The category and classification-basis dimensions are
# **derived from the `vocab` schema** so their keys are conformed with the controlled vocabulary,
# which is what lets the ontology link the two worlds.
# 
# | Table | Role |
# |---|---|
# | `gold.fact_return_line` | fact: exposure amount per counterparty per submission |
# | `gold.dim_counterparty` | SCD2 counterparty with internal type and licence |
# | `gold.dim_ifrc_category` | IFRC category, flattened with its parent (from `vocab`) |
# | `gold.dim_mapping` | classification basis: which governed mapping put the line in its category (from `vocab`) |
# | `gold.dim_submission` | the return submission |
# | `gold.dim_date` | calendar (2026) |

# CELL ********************

from pyspark.sql import functions as F

spark.sql("CREATE SCHEMA IF NOT EXISTS gold")


def save(df, table):
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)
    print(f"{table}: {spark.table(table).count()} rows")

# MARKDOWN ********************

# ## Counterparty dimension (SCD2)
# The internal type is denormalised onto the counterparty from `vocab.internal_type`.
# `licence` is the attribute that decides the Type 8 mapping (Q2).

# CELL ********************

counterparty_src = spark.createDataFrame(
    [
        (101, "4471", "Maple Leasing Ltd", "nb:T3", "leasing"),
        (102, "5120", "Maple Credit Corp", "nb:T3", "credit"),
        (103, "6230", "Cedar Credit Fund", "nb:T4", "fund"),
        (104, "8802", "Birch Platform Inc", "nb:T8", "platform"),
        (105, "8803", "Aspen Lending Inc", "nb:T8", "lending"),
    ],
    "counterparty_key bigint, cp_id string, legal_name string, internal_type_id string, licence string",
)

dim_counterparty = (
    counterparty_src.alias("c")
    .join(spark.table("vocab.internal_type").alias("t"), F.col("c.internal_type_id") == F.col("t.type_id"), "left")
    .select(
        "c.counterparty_key", "c.cp_id", "c.legal_name", "c.internal_type_id",
        F.col("t.type_label").alias("internal_type_label"), "c.licence",
        F.to_date(F.lit("2025-01-01")).alias("valid_from"),
        F.to_date(F.lit("9999-12-31")).alias("valid_to"),
        F.lit(True).alias("is_current"),
    )
)
save(dim_counterparty, "gold.dim_counterparty")

# MARKDOWN ********************

# ## IFRC category dimension (derived from `vocab.ifrc_category`)
# Same `category_key` as the vocabulary (conformed), with the parent flattened for reporting.

# CELL ********************

cat = spark.table("vocab.ifrc_category")
parent = cat.select(
    F.col("category_key").alias("p_key"),
    F.col("category_id").alias("parent_category_id"),
    F.col("pref_label").alias("parent_category_label"),
)
dim_ifrc_category = (
    cat.join(parent, cat.parent_category_key == parent.p_key, "left")
    .select(
        "category_key", "category_id",
        F.col("pref_label").alias("category_label"),
        "definition", "parent_category_id", "parent_category_label", "is_reportable",
    )
)
save(dim_ifrc_category, "gold.dim_ifrc_category")

# MARKDOWN ********************

# ## Classification-basis dimension (derived from `vocab.mapping`)
# Records **which governed mapping** placed each return line in its category.

# CELL ********************

dim_mapping = (
    spark.table("vocab.mapping")
    .select(
        "mapping_key", "mapping_id", "source_type_id", "target_category_id", "match_type",
        "condition_field", "condition_value", "status", "approved_by", "approved_on", "rationale",
    )
)
save(dim_mapping, "gold.dim_mapping")

# MARKDOWN ********************

# ## Submission and date dimensions

# CELL ********************

dim_submission = spark.createDataFrame(
    [(1, "SUB-2026Q1", "IFRC-CPB", "Northbridge Bank", "submitted", "2026-04-15", "Fictional Preparer")],
    "submission_key bigint, submission_id string, return_code string, reporting_entity string, "
    "status string, submitted_date string, prepared_by string",
).withColumn("submitted_date", F.to_date("submitted_date"))
save(dim_submission, "gold.dim_submission")

dim_date = (
    spark.sql("SELECT explode(sequence(to_date('2026-01-01'), to_date('2026-12-31'), interval 1 day)) AS date")
    .select(
        F.date_format("date", "yyyyMMdd").cast("bigint").alias("date_key"),
        "date",
        F.year("date").cast("bigint").alias("year"),
        F.quarter("date").cast("bigint").alias("quarter_number"),
        F.concat(F.lit("Q"), F.quarter("date"), F.lit(" "), F.year("date")).alias("quarter_label"),
        F.month("date").cast("bigint").alias("month_number"),
        F.date_format("date", "MMMM").alias("month_name"),
        (F.col("date") == F.last_day("date")).alias("is_month_end"),
    )
)
save(dim_date, "gold.dim_date")

# MARKDOWN ********************

# ## Fact: return lines
# One row per counterparty on the Q1 2026 submission. `exposure_amount` is decimal(38,6), the precision Fabric IQ ontologies use for decimal properties.
# category_key and mapping_key record
# the classification the pipeline applied. Amounts in CAD millions (fictional).

# CELL ********************

fact_return_line = spark.createDataFrame(
    [
        ("L-001", 1, 20260331, 101, 11, 1, "70.00"),
        ("L-002", 1, 20260331, 102, 11, 1, "30.00"),
        ("L-003", 1, 20260331, 103, 12, 2, "50.00"),
        ("L-004", 1, 20260331, 104, 15, 4, "40.00"),
        ("L-005", 1, 20260331, 105, 11, 3, "25.00"),
    ],
    "line_id string, submission_key bigint, period_date_key bigint, counterparty_key bigint, "
    "category_key bigint, mapping_key bigint, exposure_amount string",
).select(
    "line_id", "submission_key", "period_date_key", "counterparty_key", "category_key", "mapping_key",
    F.col("exposure_amount").cast("decimal(38,6)").alias("exposure_amount"),
    F.lit("CAD").alias("currency"),
)
save(fact_return_line, "gold.fact_return_line")

# CELL ********************

display(spark.sql("""
    SELECT c.parent_category_label, c.category_label, SUM(f.exposure_amount) AS total_exposure,
           COUNT(*) AS lines
    FROM gold.fact_return_line f
    JOIN gold.dim_ifrc_category c ON c.category_key = f.category_key
    GROUP BY ALL ORDER BY c.category_label
"""))

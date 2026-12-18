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

# # IFRC PoC - 01 Controlled vocabulary (`vocab` schema)
# 
# Builds the **controlled-vocabulary model**: the two vocabularies (IFRC and the bank's internal
# types), their terms, and the governed **mappings** between them. This is the system of record
# for *meaning*. Fictional data only.
# 
# | Table | Grain |
# |---|---|
# | `vocab.vocabulary` | one row per controlled vocabulary |
# | `vocab.internal_type` | one row per bank internal counterparty type |
# | `vocab.ifrc_category` | one row per IFRC counterparty category (with its broader parent) |
# | `vocab.mapping` | one row per governed crosswalk from an internal type to an IFRC category |

# CELL ********************

from pyspark.sql import functions as F

spark.sql("CREATE SCHEMA IF NOT EXISTS vocab")


def save(df, table):
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)
    print(f"{table}: {spark.table(table).count()} rows")

# MARKDOWN ********************

# ## Vocabularies
# Two controlled vocabularies: the external one the return must use, and the bank's internal one.

# CELL ********************

vocabulary = spark.createDataFrame(
    [
        ("IFRC-CPT", "IFRC Counterparty Taxonomy", "IFRC (fictional regulator)", "2026.1",
         "External controlled vocabulary. The return must be reported in these terms."),
        ("NB-ICT", "Northbridge Internal Counterparty Types", "Northbridge Bank Risk Data Office", "v7",
         "Internal classification used by the bank's source systems."),
    ],
    "vocab_id string, vocab_name string, owner string, version string, description string",
)
save(vocabulary, "vocab.vocabulary")

# MARKDOWN ********************

# ## Internal counterparty types (bank vocabulary)

# CELL ********************

internal_type = spark.createDataFrame(
    [
        ("nb:T3", "NB-ICT", "Type 3 institution", "Non-bank leasing or credit institutions."),
        ("nb:T4", "NB-ICT", "Type 4 investment fund", "Pooled investment funds."),
        ("nb:T8", "NB-ICT", "Type 8 platform", "Platform businesses. The IFRC category depends on the licence held."),
    ],
    "type_id string, vocab_id string, type_label string, definition string",
)
save(internal_type, "vocab.internal_type")

# MARKDOWN ********************

# ## IFRC counterparty categories (regulator vocabulary)
# `parent_category_key` gives the broader term: B1, B2 and B5 all sit under Category B.

# CELL ********************

ifrc_category = spark.createDataFrame(
    [
        (10, "ifrc:CAT_B", "IFRC-CPT", "Category B", "Non-bank financial counterparties (grouping term).", None, False),
        (11, "ifrc:B1", "IFRC-CPT", "Non-bank lender", "Lends from its own balance sheet without a banking licence.", 10, True),
        (12, "ifrc:B2", "IFRC-CPT", "Investment fund", "Collective investment undertaking.", 10, True),
        (15, "ifrc:B5", "IFRC-CPT", "Platform lender", "Intermediates loans between third parties via a platform.", 10, True),
    ],
    "category_key bigint, category_id string, vocab_id string, pref_label string, definition string, "
    "parent_category_key bigint, is_reportable boolean",
)
save(ifrc_category, "vocab.ifrc_category")

# MARKDOWN ********************

# ## Governed mappings (the crosswalk)
# Each mapping is a first-class, approved object with a match type (SKOS style), an optional
# **condition** on a counterparty attribute, an approver and a rationale.
# 
# Type 8 has **two** candidate mappings: the counterparty's `licence` decides which applies (Q2).

# CELL ********************

mapping = (
    spark.createDataFrame(
        [
            (1, "MAP-03", "nb:T3", 11, "ifrc:B1", "exactMatch", "", "", "approved",
             "Fictional Regulatory Steward", "2025-12-10",
             "Type 3 institutions are non-bank leasing or credit lenders; IFRC B1 covers the same population."),
            (2, "MAP-04", "nb:T4", 12, "ifrc:B2", "exactMatch", "", "", "approved",
             "Fictional Regulatory Steward", "2025-12-10",
             "Type 4 investment funds correspond directly to IFRC B2."),
            (3, "MAP-08-B1", "nb:T8", 11, "ifrc:B1", "narrowMatch", "licence", "lending", "approved",
             "Fictional Regulatory Steward", "2026-02-20",
             "Type 8 platforms holding a lending licence lend on their own balance sheet, so they are non-bank lenders (B1)."),
            (4, "MAP-08-B5", "nb:T8", 15, "ifrc:B5", "narrowMatch", "licence", "platform", "approved",
             "Fictional Regulatory Steward", "2026-02-20",
             "Type 8 platforms holding a platform licence only intermediate loans, so they are platform lenders (B5)."),
        ],
        "mapping_key bigint, mapping_id string, source_type_id string, target_category_key bigint, "
        "target_category_id string, match_type string, condition_field string, condition_value string, "
        "status string, approved_by string, approved_on string, rationale string",
    )
    .withColumn("approved_on", F.to_date("approved_on"))
)
save(mapping, "vocab.mapping")

# CELL ********************

display(spark.sql("""
    SELECT m.mapping_id, t.type_label AS internal_type, c.pref_label AS ifrc_category,
           m.match_type, m.condition_field, m.condition_value, m.status
    FROM vocab.mapping m
    JOIN vocab.internal_type t ON t.type_id = m.source_type_id
    JOIN vocab.ifrc_category c ON c.category_key = m.target_category_key
    ORDER BY m.mapping_key
"""))

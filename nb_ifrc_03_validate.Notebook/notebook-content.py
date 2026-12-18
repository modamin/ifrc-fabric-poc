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

# # IFRC PoC - 03 Validate the return against the vocabulary
# 
# Checks that every return line's classification is **explained by an approved mapping** in the
# controlled vocabulary. These are the same rules the ontology makes explorable in the demo.
# 
# 1. Every line uses an approved mapping.
# 2. The mapping starts from the counterparty's internal type.
# 3. If the mapping has a condition, the counterparty satisfies it (e.g. `licence = platform`).
# 4. The line's category is the mapping's target category, and that category is reportable.
# 5. Conformed keys: every gold dimension key exists in `vocab`.

# CELL ********************

from pyspark.sql import functions as F

lines = (
    spark.table("gold.fact_return_line").alias("f")
    .join(spark.table("gold.dim_counterparty").alias("c"), "counterparty_key")
    .join(spark.table("vocab.mapping").alias("m"), "mapping_key", "left")
    .join(spark.table("vocab.ifrc_category").alias("k"), F.col("f.category_key") == F.col("k.category_key"), "left")
)

checked = lines.select(
    "f.line_id", "c.cp_id", "c.legal_name", "c.internal_type_id", "c.licence", "m.mapping_id",
    "k.category_id",
    (F.col("m.status") == "approved").alias("approved_mapping"),
    (F.col("m.source_type_id") == F.col("c.internal_type_id")).alias("type_matches"),
    (
        (F.coalesce(F.col("m.condition_field"), F.lit("")) == "")
        | ((F.col("m.condition_field") == "licence") & (F.col("m.condition_value") == F.col("c.licence")))
    ).alias("condition_met"),
    ((F.col("m.target_category_key") == F.col("f.category_key")) & F.col("k.is_reportable")).alias("category_matches"),
)
checked = checked.withColumn(
    "valid", F.col("approved_mapping") & F.col("type_matches") & F.col("condition_met") & F.col("category_matches")
)
display(checked.orderBy("line_id"))

# MARKDOWN ********************

# ### Each Type 8 counterparty must match exactly one approved mapping (no ambiguity)

# CELL ********************

candidates = (
    spark.table("gold.dim_counterparty").alias("c")
    .join(spark.table("vocab.mapping").alias("m"), F.col("m.source_type_id") == F.col("c.internal_type_id"))
    .where(
        (F.col("m.status") == "approved")
        & (
            (F.col("m.condition_field") == "")
            | ((F.col("m.condition_field") == "licence") & (F.col("m.condition_value") == F.col("c.licence")))
        )
    )
    .groupBy("c.cp_id", "c.legal_name")
    .agg(F.count("*").alias("applicable_mappings"), F.collect_list("m.mapping_id").alias("mapping_ids"))
)
display(candidates.orderBy("cp_id"))

# CELL ********************

invalid = checked.where(~F.col("valid")).count()
ambiguous = candidates.where(F.col("applicable_mappings") != 1).count()
orphans = (
    spark.table("gold.dim_ifrc_category").join(spark.table("vocab.ifrc_category"), "category_key", "left_anti").count()
    + spark.table("gold.dim_mapping").join(spark.table("vocab.mapping"), "mapping_key", "left_anti").count()
)
total = spark.table("gold.fact_return_line").agg(F.sum("exposure_amount")).first()[0]

print(f"invalid lines={invalid}, ambiguous counterparties={ambiguous}, orphan keys={orphans}, total exposure={total}")
assert invalid == 0, "Some return lines are not explained by an approved mapping"
assert ambiguous == 0, "Some counterparties match zero or several approved mappings"
assert orphans == 0, "Gold dimension keys are not conformed with vocab"
assert float(total) == 215.0, f"Unexpected total exposure {total}"
print("All validations passed")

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

# # IFRC PoC - 08 Publish the steward's vocabulary
# 
# Triggered by the **Publish** button in the vocab-steward app (a Rayfin Function starts this
# notebook with the app's vocabulary as the `vocab_json` parameter). It:
# 
# 1. validates the payload (only **approved** mappings, every reference resolves);
# 2. overwrites `vocab.internal_type`, `vocab.ifrc_category` and `vocab.mapping`, keeping the
#    surrogate keys of existing terms stable and allocating new keys for new ones;
# 3. re-derives the gold dimensions and **reclassifies every return line** with the published
#    crosswalk (a line no approved mapping covers is left unclassified);
# 4. appends an audit row to `vocab.publish_log`;
# 5. refreshes the Direct Lake semantic model and the ontology graphs so `on_ifrc` reflects it.

# PARAMETERS CELL ********************

vocab_json = ""
published_by = "manual run"

# CELL ********************

import json
import time
from datetime import date, datetime, timezone

import requests
from pyspark.sql import functions as F

from collections import Counter

if not vocab_json.strip():
    notebookutils.notebook.exit("Nothing to publish: start this notebook from the vocab-steward app's Publish button.")
payload = json.loads(vocab_json)

types = payload["types"]
categories = payload["categories"]
mappings = [m for m in payload["mappings"] if m.get("status") == "approved"]

type_ids = {t["type_id"] for t in types}
category_ids = {c["category_id"] for c in categories}
all_ids = Counter([t["type_id"] for t in types] + [c["category_id"] for c in categories] + [m["mapping_id"] for m in mappings])
problems = [f"duplicate id {i}" for i, n in all_ids.items() if n > 1]
problems += [f"{c['category_id']}: parent {c['parent_category_id']} not found" for c in categories
             if c.get("parent_category_id") and c["parent_category_id"] not in category_ids]
problems += [f"{m['mapping_id']}: internal type {m['source_type_id']} not found" for m in mappings if m["source_type_id"] not in type_ids]
problems += [f"{m['mapping_id']}: IFRC category {m['target_category_id']} not found" for m in mappings
             if m["target_category_id"] not in category_ids]
if problems:
    raise ValueError("Publish rejected: " + "; ".join(problems))
print(f"Publishing {len(types)} types, {len(categories)} categories, {len(mappings)} approved mappings (by {published_by})")

# MARKDOWN ********************

# ## Stable surrogate keys
# Gold and the ontology join on `category_key` / `mapping_key`, so existing terms keep their keys.

# CELL ********************

def existing_keys(table, id_col, key_col):
    try:
        return {r[id_col]: r[key_col] for r in spark.table(table).select(id_col, key_col).collect()}
    except Exception:
        return {}


def assign(ids, known):
    keys, next_key = {}, max(known.values(), default=0) + 1
    for i in ids:
        if i in known:
            keys[i] = known[i]
        else:
            keys[i], next_key = next_key, next_key + 1
    return keys


cat_key = assign([c["category_id"] for c in categories], existing_keys("vocab.ifrc_category", "category_id", "category_key"))
map_key = assign([m["mapping_id"] for m in mappings], existing_keys("vocab.mapping", "mapping_id", "mapping_key"))


def save(df, table):
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)
    print(f"{table}: {spark.table(table).count()} rows")

# MARKDOWN ********************

# ## Overwrite the controlled vocabulary

# CELL ********************

save(spark.createDataFrame(
    [(t["type_id"], t["vocab_id"], t["type_label"], t.get("definition")) for t in types],
    "type_id string, vocab_id string, type_label string, definition string",
), "vocab.internal_type")

save(spark.createDataFrame(
    [(cat_key[c["category_id"]], c["category_id"], c["vocab_id"], c["pref_label"], c.get("definition"),
      cat_key.get(c.get("parent_category_id")), bool(c.get("is_reportable", True))) for c in categories],
    "category_key bigint, category_id string, vocab_id string, pref_label string, definition string, "
    "parent_category_key bigint, is_reportable boolean",
), "vocab.ifrc_category")

save(spark.createDataFrame(
    [(map_key[m["mapping_id"]], m["mapping_id"], m["source_type_id"], cat_key[m["target_category_id"]],
      m["target_category_id"], m["match_type"], m.get("condition_field") or "", m.get("condition_value") or "",
      "approved", m.get("approved_by"), date.fromisoformat(m["approved_on"][:10]) if m.get("approved_on") else None,
      m.get("rationale")) for m in mappings],
    "mapping_key bigint, mapping_id string, source_type_id string, target_category_key bigint, "
    "target_category_id string, match_type string, condition_field string, condition_value string, "
    "status string, approved_by string, approved_on date, rationale string",
), "vocab.mapping")

# MARKDOWN ********************

# ## Re-derive gold from the published vocabulary
# Same logic as notebook 02 for the dimensions; the fact is **reclassified**: for each counterparty,
# a conditional mapping whose condition matches wins over an unconditional one.

# CELL ********************

current = spark.table("gold.dim_counterparty").drop("internal_type_label")
cp = spark.createDataFrame(current.collect(), current.schema).alias("c")  # detach from the table being overwritten
save(
    cp.join(spark.table("vocab.internal_type").alias("t"), F.col("c.internal_type_id") == F.col("t.type_id"), "left")
    .select("c.counterparty_key", "c.cp_id", "c.legal_name", "c.internal_type_id",
            F.col("t.type_label").alias("internal_type_label"), "c.licence", "c.valid_from", "c.valid_to", "c.is_current"),
    "gold.dim_counterparty",
)

cat = spark.table("vocab.ifrc_category")
parent = cat.select(F.col("category_key").alias("p_key"), F.col("category_id").alias("parent_category_id"),
                    F.col("pref_label").alias("parent_category_label"))
save(
    cat.join(parent, cat.parent_category_key == parent.p_key, "left")
    .select("category_key", "category_id", F.col("pref_label").alias("category_label"), "definition",
            "parent_category_id", "parent_category_label", "is_reportable"),
    "gold.dim_ifrc_category",
)
save(
    spark.table("vocab.mapping").select("mapping_key", "mapping_id", "source_type_id", "target_category_id", "match_type",
                                        "condition_field", "condition_value", "status", "approved_by", "approved_on", "rationale"),
    "gold.dim_mapping",
)


def classify(row):
    candidates = [m for m in mappings if m["source_type_id"] == row["internal_type_id"]]
    conditional = [m for m in candidates if m.get("condition_field")
                   and str(row.asDict().get(m["condition_field"], "")) == m.get("condition_value")]
    plain = [m for m in candidates if not m.get("condition_field")]
    chosen = (conditional or plain or [None])[0]
    return (cat_key[chosen["target_category_id"]], map_key[chosen["mapping_id"]]) if chosen else (None, None)


classes = {r["counterparty_key"]: classify(r) for r in spark.table("gold.dim_counterparty").collect()}
fact = spark.table("gold.fact_return_line").collect()
fact_rows = [(r["line_id"], r["submission_key"], r["period_date_key"], r["counterparty_key"],
              *classes.get(r["counterparty_key"], (None, None)), r["exposure_amount"], r["currency"]) for r in fact]
save(spark.createDataFrame(
    fact_rows,
    "line_id string, submission_key bigint, period_date_key bigint, counterparty_key bigint, category_key bigint, "
    "mapping_key bigint, exposure_amount decimal(38,6), currency string",
), "gold.fact_return_line")
unclassified = [r[0] for r in fact_rows if r[4] is None]
print("Unclassified return lines:", unclassified or "none")

# MARKDOWN ********************

# ## Audit trail

# CELL ********************

published_at = datetime.now(timezone.utc).replace(tzinfo=None)
spark.createDataFrame(
    [(published_at, published_by, len(types), len(categories), len(mappings), ",".join(unclassified))],
    "published_at timestamp, published_by string, types int, categories int, mappings int, unclassified_lines string",
).write.format("delta").mode("append").saveAsTable("vocab.publish_log")

# MARKDOWN ********************

# ## Refresh the semantic model and the ontology graphs

# CELL ********************

ws = notebookutils.runtime.context["currentWorkspaceId"]
headers = {"Authorization": f"Bearer {notebookutils.credentials.getToken('pbi')}"}
api = "https://api.fabric.microsoft.com/v1"
items = requests.get(f"{api}/workspaces/{ws}/items", headers=headers).json()["value"]

for sm in [i for i in items if i["type"] == "SemanticModel" and i["displayName"].startswith("sm_ifrc")]:
    r = requests.post(f"https://api.powerbi.com/v1.0/myorg/groups/{ws}/datasets/{sm['id']}/refreshes", headers=headers, json={})
    print("Semantic model refresh", sm["displayName"], r.status_code)

jobs = []
for g in [i for i in items if i["type"] == "GraphModel" and i["displayName"].startswith("on_ifrc")]:
    r = requests.post(f"{api}/workspaces/{ws}/graphModels/{g['id']}/jobs/refreshGraph/instances", headers=headers)
    print("Graph refresh", g["displayName"], r.status_code)
    if r.status_code == 202:
        jobs.append((g["displayName"], r.headers["Location"]))

deadline = time.time() + 900
for name, url in jobs:
    while True:
        status = requests.get(url, headers=headers).json().get("status")
        if status in ("Completed", "Failed", "Cancelled", "Deduped") or time.time() > deadline:
            print(name, status)
            if status == "Failed":
                raise RuntimeError(f"Graph refresh failed for {name}")
            break
        time.sleep(15)

# CELL ********************

display(spark.sql("""
    SELECT f.line_id, c.legal_name, c.internal_type_id, c.licence, m.mapping_id, k.category_id, f.exposure_amount
    FROM gold.fact_return_line f
    JOIN gold.dim_counterparty c ON c.counterparty_key = f.counterparty_key
    LEFT JOIN gold.dim_mapping m ON m.mapping_key = f.mapping_key
    LEFT JOIN gold.dim_ifrc_category k ON k.category_key = f.category_key
    ORDER BY f.line_id
"""))

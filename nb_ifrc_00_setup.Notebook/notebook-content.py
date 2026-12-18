# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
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

# # IFRC PoC - 00 Setup
# 
# Builds the whole PoC in order, from the controlled vocabulary to the data agent:
# 
# | Step | Notebook | Builds |
# |---|---|---|
# | 1 | `nb_ifrc_01_vocabulary` | `vocab` schema: vocabularies, internal types, IFRC categories, mappings |
# | 2 | `nb_ifrc_02_gold_star` | `gold` schema: the return as a star (fact + dimensions) |
# | 3 | `nb_ifrc_03_validate` | data checks across `vocab` and `gold` |
# | 4 | `nb_ifrc_04_semantic_model` | Direct Lake semantic model `sm_ifrc` |
# | 5 | `nb_ifrc_05_ontology` | ontology `on_ifrc` (and its graph) |
# | 6 | `nb_ifrc_07_data_agents` | data agent `da_ifrc` (ontology + semantic model) |
# 
# Every step is create-or-update, so a plain rerun is safe. Set `reset` to start from a clean state:
# 
# - `none` (default): just rerun the steps.
# - `data`: first drop every table in `vocab` and `gold` (this discards vocabulary changes published from
#   the vocab-steward app; the seed vocabulary is reloaded).
# - `all`: `data`, plus delete the data agent, ontology and semantic model so they are recreated from scratch.
#   After an `all` reset, open the ontology once in the portal (Manage graph) to initialise its graph.


# PARAMETERS CELL ********************

reset = "none"  # none | data | all

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import time
import sempy.fabric as fabric

assert reset in ("none", "data", "all"), f"reset must be none, data or all (got {reset!r})"
SKILL = {"x-ms-fabric-skill": "ontology-cli"}
WS = fabric.get_workspace_id()
client = fabric.FabricRestClient()
STEPS = ["nb_ifrc_01_vocabulary", "nb_ifrc_02_gold_star", "nb_ifrc_03_validate",
         "nb_ifrc_04_semantic_model", "nb_ifrc_05_ontology", "nb_ifrc_07_data_agents"]
ITEMS = [("DataAgent", "da_ifrc"), ("Ontology", "on_ifrc"), ("SemanticModel", "sm_ifrc")]

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Reset (optional)

# CELL ********************

if reset in ("data", "all"):
    for schema in ("vocab", "gold"):
        if spark.catalog.databaseExists(schema):
            for t in spark.catalog.listTables(schema):
                spark.sql(f"DROP TABLE IF EXISTS {schema}.{t.name}")
                print(f"Dropped {schema}.{t.name}")

if reset == "all":
    for item_type, name in ITEMS:  # dependants first: agent -> ontology -> model
        items = client.get(f"v1/workspaces/{WS}/items?type={item_type}", headers=SKILL).json()["value"]
        for item in [i for i in items if i["displayName"] == name]:
            r = client.delete(f"v1/workspaces/{WS}/items/{item['id']}", headers=SKILL)
            assert r.status_code == 200, f"Could not delete {name}: {r.status_code} {r.text}"
            print(f"Deleted {item_type} {name}")
    time.sleep(10)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# MARKDOWN ********************

# ## Run the steps in order

# CELL ********************

for step in STEPS:
    start = time.time()
    print(f"Running {step} ...", flush=True)
    result = notebookutils.notebook.run(step, 1800)
    print(f"  done in {time.time() - start:.0f}s{f': {result}' if result else ''}", flush=True)
print("All steps completed. Open the ontology in the portal if its graph needs (re)initialising.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

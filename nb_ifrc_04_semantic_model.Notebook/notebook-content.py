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

# # IFRC PoC - 04 Semantic model (Direct Lake over `gold`)
# 
# Creates (or updates) the Direct Lake semantic model **`sm_ifrc`** over the gold star.
# It answers **"how much?"**: `Total Exposure` is a measure, and the category hierarchy rolls
# B1/B2/B5 up to Category B.
# 
# Table data is never copied: Direct Lake reads the `gold` Delta tables in place. Column lists
# are read from the live Delta schemas so the model always matches the tables. The only non-Spark
# code is the Fabric REST call (via `sempy`, preinstalled in Fabric) that saves the TMDL.

# CELL ********************

import base64, json, time, uuid
import sempy.fabric as fabric

MODEL_NAME = "sm_ifrc"
SKILL = {"x-ms-fabric-skill": "semantic-model-authoring"}
WS = fabric.get_workspace_id()
LH = fabric.get_lakehouse_id()
client = fabric.FabricRestClient()
FOLDER = "IFRC Ontology PoC"
NS = uuid.UUID("0c6f2a51-7d3e-4c1b-9f0e-5a2b6c7d8e91")


def tag(*parts):
    return str(uuid.uuid5(NS, "|".join(parts)))

# MARKDOWN ********************

# ## Model design
# Business-friendly table and column names; keys hidden; the raw amount is hidden behind an
# explicit measure.

# CELL ********************

TABLES = {
    # table name: (gold table, description, hidden columns, {column: display name})
    "Return Line": ("fact_return_line", "One line of the Q1 2026 IFRC Category B return: one counterparty on one submission.",
                    {"submission_key", "period_date_key", "counterparty_key", "category_key", "mapping_key", "exposure_amount"},
                    {"line_id": "Line ID"}),
    "Counterparty": ("dim_counterparty", "Counterparty with the bank's internal type and the licence that drives Type 8 classification.",
                     {"counterparty_key"}, {"cp_id": "Counterparty ID", "internal_type_id": "Internal Type ID"}),
    "IFRC Category": ("dim_ifrc_category", "IFRC counterparty category from the controlled vocabulary, with its broader parent.",
                      {"category_key"}, {"category_id": "Category ID", "parent_category_id": "Parent Category ID"}),
    "Classification Basis": ("dim_mapping", "The governed mapping that placed the return line in its IFRC category.",
                             {"mapping_key"}, {"mapping_id": "Mapping ID", "source_type_id": "Source Type ID",
                                               "target_category_id": "Target Category ID"}),
    "Submission": ("dim_submission", "The return submission the line was filed in.", {"submission_key"},
                   {"submission_id": "Submission ID"}),
    "Date": ("dim_date", "Calendar date.", {"date_key"}, {}),
}
RELATIONSHIPS = [  # (from table, from col, to table, to col)
    ("Return Line", "counterparty_key", "Counterparty", "counterparty_key"),
    ("Return Line", "category_key", "IFRC Category", "category_key"),
    ("Return Line", "mapping_key", "Classification Basis", "mapping_key"),
    ("Return Line", "submission_key", "Submission", "submission_key"),
    ("Return Line", "period_date_key", "Date", "date_key"),
]
MEASURES_TABLE = "_Measures"  # "Measures" is reserved in Analysis Services
MEASURES = [
    ("Total Exposure", "SUM('Return Line'[Exposure Amount])", "#,##0.00",
     "Reported exposure in CAD millions (sum of return-line amounts)."),
    ("Counterparty Count", "DISTINCTCOUNT('Return Line'[Counterparty Key])", "0",
     "Number of distinct counterparties reported."),
    ("Line Count", "COUNTROWS('Return Line')", "0", "Number of return lines."),
]
TMDL_TYPES = {"string": "string", "bigint": "int64", "int": "int64", "boolean": "boolean",
              "date": "dateTime", "timestamp": "dateTime", "double": "double"}


def tmdl_type(spark_type):
    return "decimal" if spark_type.startswith("decimal") else TMDL_TYPES[spark_type]


def display_name(table, col):
    return TABLES[table][3].get(col, col.replace("_", " ").title())


def q(name):
    return f"'{name}'" if not name.isidentifier() else name

# MARKDOWN ********************

# ## Generate TMDL from the live Delta schemas

# CELL ********************

parts = {}
for table, (source, desc, hidden, _) in TABLES.items():
    lines = [f"/// {desc}", f"table {q(table)}", f"\tlineageTag: {tag('t', table)}"]
    if table == "Date":
        lines.append("\tdataCategory: Time")
    lines.append("")
    for field in spark.table(f"gold.{source}").schema.fields:
        col, dtype = field.name, tmdl_type(field.dataType.simpleString())
        lines += [f"\tcolumn {q(display_name(table, col))}", f"\t\tdataType: {dtype}"]
        if table == "Date" and col == "date":
            lines += ["\t\tisKey", "\t\tformatString: yyyy-mm-dd"]
        if dtype == "decimal":
            lines.append("\t\tformatString: #,##0.00")
        if col in hidden:
            lines.append("\t\tisHidden")
        if table == "Date" and col == "month_name":
            lines.append("\t\tsortByColumn: 'Month Number'")
        lines += [f"\t\tlineageTag: {tag('c', table, col)}", "\t\tsummarizeBy: none",
                  f"\t\tsourceColumn: {col}", ""]
    if table == "IFRC Category":
        lines += ["\thierarchy 'Category Hierarchy'", f"\t\tlineageTag: {tag('h', table)}", "",
                  "\t\tlevel 'Parent Category'", f"\t\t\tlineageTag: {tag('l', 'parent')}",
                  "\t\t\tcolumn: 'Parent Category Label'", "",
                  "\t\tlevel Category", f"\t\t\tlineageTag: {tag('l', 'category')}",
                  "\t\t\tcolumn: 'Category Label'", ""]
    lines += [f"\tpartition {q(table)} = entity", "\t\tmode: directLake", "\t\tsource",
              f"\t\t\tentityName: {source}", "\t\t\tschemaName: gold", "\t\t\texpressionSource: DatabaseQuery", ""]
    parts[f"definition/tables/{table}.tmdl"] = "\n".join(lines) + "\n"

# Measures live in their own table: a one-row calculated table (no Direct Lake reference) with a hidden column.
lines = ["/// Governed measures for the IFRC Category B return.", f"table {MEASURES_TABLE}",
         f"\tlineageTag: {tag('t', MEASURES_TABLE)}", ""]
for m, expr, fmt, mdesc in MEASURES:
    lines += [f"\t/// {mdesc}", f"\tmeasure {q(m)} = {expr}", f"\t\tformatString: {fmt}",
              f"\t\tlineageTag: {tag('m', m)}", ""]
lines += ["\tcolumn Value", "\t\tdataType: string", "\t\tisHidden", f"\t\tlineageTag: {tag('c', MEASURES_TABLE, 'Value')}",
          "\t\tsummarizeBy: none", "\t\tisNameInferred", "\t\tsourceColumn: [Value]", "",
          f"\tpartition {MEASURES_TABLE} = calculated", "\t\tmode: import", '\t\tsource = {""}', ""]
parts[f"definition/tables/{MEASURES_TABLE}.tmdl"] = "\n".join(lines) + "\n"

rels = []
for ft, fc, tt, tc in RELATIONSHIPS:
    rels += [f"relationship {tag('r', ft, fc)}",
             f"\tfromColumn: {q(ft)}.{q(display_name(ft, fc))}",
             f"\ttoColumn: {q(tt)}.{q(display_name(tt, tc))}", ""]
parts["definition/relationships.tmdl"] = "\n".join(rels) + "\n"
parts["definition/expressions.tmdl"] = (
    "expression DatabaseQuery =\n\t\tlet\n\t\t    Source = AzureStorage.DataLake("
    f"\"https://onelake.dfs.fabric.microsoft.com/{WS}/{LH}\", [HierarchicalNavigation=true])\n"
    f"\t\tin\n\t\t    Source\n\tlineageTag: {tag('e', 'DatabaseQuery')}\n")
parts["definition/model.tmdl"] = (
    "model Model\n\tculture: en-US\n\tdefaultPowerBIDataSourceVersion: powerBI_V3\n"
    "\tdiscourageImplicitMeasures\n\tsourceQueryCulture: en-US\n\n"
    + "".join(f"ref table {q(t)}\n" for t in [MEASURES_TABLE, *TABLES]))
parts["definition/database.tmdl"] = "database\n\tcompatibilityLevel: 1604\n"
parts["definition.pbism"] = json.dumps({"version": "4.2", "settings": {}})

print(parts["definition/tables/Return Line.tmdl"])

# MARKDOWN ********************

# ## Create or update the semantic model (Fabric REST via sempy)

# CELL ********************

def wait(response):
    """Follow a Fabric long-running operation to completion."""
    if response.status_code not in (200, 201, 202):
        raise RuntimeError(f"{response.status_code}: {response.text}")
    if response.status_code != 202:
        return
    location = "v1/" + response.headers["Location"].split("/v1/", 1)[1]
    while True:
        time.sleep(int(response.headers.get("Retry-After", 3)))
        state = client.get(location, headers=SKILL).json()
        if state.get("status") in ("Succeeded", "Failed"):
            if state["status"] == "Failed":
                raise RuntimeError(json.dumps(state))
            return


def folder_id():
    folders = client.get(f"v1/workspaces/{WS}/folders", headers=SKILL).json()["value"]
    return next((x["id"] for x in folders if x["displayName"] == FOLDER), None)


definition = {"parts": [{"path": p, "payload": base64.b64encode(t.encode()).decode(), "payloadType": "InlineBase64"}
                        for p, t in parts.items()]}
existing = [m for m in client.get(f"v1/workspaces/{WS}/semanticModels", headers=SKILL).json()["value"]
            if m["displayName"] == MODEL_NAME]
if existing:
    model_id = existing[0]["id"]
    wait(client.post(f"v1/workspaces/{WS}/semanticModels/{model_id}/updateDefinition",
                     json={"definition": definition}, headers=SKILL))
    print(f"Updated {MODEL_NAME} ({model_id})")
else:
    body = {"displayName": MODEL_NAME, "definition": definition, "folderId": folder_id(),
            "description": "IFRC PoC: Direct Lake star over the gold return (how much)."}
    wait(client.post(f"v1/workspaces/{WS}/semanticModels", json=body, headers=SKILL))
    print(f"Created {MODEL_NAME}")

# MARKDOWN ********************

# ## Refresh (reframe) and test the measures

# CELL ********************

def retry(action, attempts=10, delay=15):
    """A newly saved model can take a short while to become queryable."""
    for attempt in range(attempts):
        try:
            return action()
        except Exception as exc:
            if attempt == attempts - 1:
                raise
            print(f"Waiting for model ({type(exc).__name__}: {str(exc)[:150]})")
            time.sleep(delay)


retry(lambda: fabric.refresh_dataset(MODEL_NAME, workspace=WS))
for _ in range(20):
    time.sleep(10)
    latest = fabric.list_refresh_requests(MODEL_NAME, workspace=WS).iloc[0]
    if latest["Status"] not in ("Unknown", "NotStarted", "InProgress"):
        break
print("Refresh:", latest["Status"])
assert latest["Status"] == "Completed", latest.to_dict()

result = retry(lambda: fabric.evaluate_dax(MODEL_NAME, """
EVALUATE
SUMMARIZECOLUMNS(
    'IFRC Category'[Parent Category Label], 'IFRC Category'[Category Label],
    "Total Exposure", [Total Exposure], "Counterparties", [Counterparty Count])
ORDER BY 'IFRC Category'[Category Label]
""", workspace=WS))
display(result)
total = fabric.evaluate_dax(MODEL_NAME, 'EVALUATE ROW("Total", [Total Exposure])', workspace=WS).iloc[0, 0]
assert float(total) == 215.0, f"Unexpected Total Exposure {total}"
print("Semantic model OK: Total Exposure =", total)

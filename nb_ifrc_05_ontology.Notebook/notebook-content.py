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

# # IFRC PoC - 05 Ontology (Fabric IQ, links `vocab` and `gold`)
# 
# Creates (or updates) the new-experience ontology **`on_ifrc`**. It binds entity types to
# Delta tables in **both** schemas and declares the relationships between them. That makes the
# shared keys (`category_key`, `mapping_key`, `internal_type_id`) navigable meaning, so an agent
# can answer **"what and why?"**:
# 
# - **Q1**: counterparty 4471 is Type 3. What IFRC category is it reported under? (B1 via MAP-03)
# - **Q2**: counterparty 8802 could map to two categories. Which applies and why? (B5 via MAP-08-B5,
#   because `licence = platform`)
# 
# Property lists are read from the live Delta schemas. Business **rules** (natural language, linked
# to entities, properties and relationships) tell an agent how to interpret the governed mappings.
# The only non-Spark code is the Fabric REST call (via `sempy`) that saves the ontology definition.
# 
# After this notebook succeeds, open the ontology in the portal and select **Manage graph** to
# populate the graph (one click, required once and after data changes).

# CELL ********************

import base64, json, time, uuid
from datetime import datetime, timezone
import sempy.fabric as fabric

ONTOLOGY_NAME = "on_ifrc"
SKILL = {"x-ms-fabric-skill": "ontology-cli"}
WS = fabric.get_workspace_id()
WS_NAME = fabric.resolve_workspace_name(WS)
LH = fabric.get_lakehouse_id()
client = fabric.FabricRestClient()
FOLDER = "IFRC Ontology PoC"
lakehouse = client.get(f"v1/workspaces/{WS}/lakehouses/{LH}", headers=SKILL).json()
LH_NAME = lakehouse["displayName"]
SQL_ENDPOINT = lakehouse["properties"]["sqlEndpointProperties"]["connectionString"]
NS = uuid.UUID("9a3c1e57-4b2d-4f68-8e1a-2d5c7b9f0a13")
print(WS_NAME, LH_NAME, SQL_ENDPOINT)


def tag(*parts):
    return str(uuid.uuid5(NS, "|".join(parts)))

# MARKDOWN ********************

# ## Ontology design
# Vocabulary entities bind to `vocab`; return entities bind to `gold`. Relationships cross the
# schema boundary, e.g. `ReturnLine -reportedUnder-> IfrcCategory` (gold to vocab).

# CELL ********************

ENTITIES = [  # (entity, schema, table, key, description, synonyms)
    ("Vocabulary", "vocab", "vocabulary", "vocab_id",
     "A controlled vocabulary: the regulator's IFRC taxonomy or the bank's internal counterparty types.",
     ["taxonomy", "code list"]),
    ("InternalType", "vocab", "internal_type", "type_id",
     "A bank internal counterparty type, for example Type 3 institution or Type 8 platform.",
     ["internal type", "bank type", "internal classification"]),
    ("IfrcCategory", "vocab", "ifrc_category", "category_key",
     "An IFRC counterparty category. B1, B2 and B5 are reportable sub-categories of Category B.",
     ["IFRC category", "regulatory category", "reporting category"]),
    ("Mapping", "vocab", "mapping", "mapping_key",
     "A governed, approved crosswalk from an internal type to an IFRC category. When a condition is set, "
     "it applies only to counterparties whose attribute (condition_field) equals condition_value.",
     ["crosswalk", "classification rule", "mapping rule"]),
    ("Counterparty", "gold", "dim_counterparty", "counterparty_key",
     "A legal entity the bank is exposed to, identified by cp_id, with its internal type and licence.",
     ["counterparty", "client", "obligor"]),
    ("ReturnLine", "gold", "fact_return_line", "line_id",
     "A line of the IFRC Category B return: the exposure reported for one counterparty, the category it "
     "was reported under and the mapping that justified it.",
     ["return line", "reported exposure"]),
    ("Submission", "gold", "dim_submission", "submission_key",
     "A filed IFRC return submission.", ["submission", "filing"]),
]
RELATIONSHIPS = [  # (name, from entity, from column, to entity, to column, description)
    ("belongsToVocabulary", "InternalType", "vocab_id", "Vocabulary", "vocab_id", "An internal type is a term of a vocabulary."),
    ("categoryInVocabulary", "IfrcCategory", "vocab_id", "Vocabulary", "vocab_id", "An IFRC category is a term of a vocabulary."),
    ("mapsFrom", "Mapping", "source_type_id", "InternalType", "type_id", "A mapping starts from one internal type."),
    ("mapsTo", "Mapping", "target_category_key", "IfrcCategory", "category_key", "A mapping targets one IFRC category."),
    ("hasInternalType", "Counterparty", "internal_type_id", "InternalType", "type_id", "A counterparty is classified internally with one type."),
    ("reportsOn", "ReturnLine", "counterparty_key", "Counterparty", "counterparty_key", "A return line reports one counterparty."),
    ("reportedUnder", "ReturnLine", "category_key", "IfrcCategory", "category_key", "The IFRC category the line was reported under."),
    ("basedOn", "ReturnLine", "mapping_key", "Mapping", "mapping_key", "The approved mapping that justified the line's category."),
    ("filedIn", "ReturnLine", "submission_key", "Submission", "submission_key", "The submission the line was filed in."),
]
# Business rules: natural-language guidance that agents read (via the ontology MCP) to interpret the
# vocabulary. They are not executed. Individual mappings stay as data in vocab.mapping, so rules never
# duplicate them.
# (name, category, statement, {entity: [properties] (empty = whole entity)}, [relationships])
RULES = [
    ("ApprovedMappingsOnly", "governance",
     "A counterparty's IFRC category may only be justified by a Mapping whose status is approved. "
     "Mappings with any other status must be ignored.",
     {"Mapping": ["status", "approved_by", "approved_on"], "ReturnLine": []}, ["basedOn"]),
    ("ExactMatchApplies", "classification",
     "A Mapping whose match_type is exactMatch applies to every Counterparty that has the Mapping's source "
     "InternalType, with no further condition.",
     {"Mapping": ["match_type", "source_type_id"], "Counterparty": ["internal_type_id"], "InternalType": []},
     ["mapsFrom", "hasInternalType"]),
    ("NarrowMatchCondition", "classification",
     "A Mapping whose match_type is narrowMatch applies to a Counterparty of its source InternalType only when "
     "the Counterparty attribute named in condition_field (for example licence) equals the Mapping's "
     "condition_value. If the condition is not met, that Mapping does not apply to the Counterparty.",
     {"Mapping": ["match_type", "condition_field", "condition_value"], "Counterparty": ["licence"]},
     ["mapsFrom", "hasInternalType", "mapsTo"]),
    ("SingleApplicableMapping", "guardrail",
     "Each Counterparty must be classified by exactly one applicable approved Mapping. If no Mapping or more "
     "than one Mapping applies, the classification is unresolved and the Counterparty must not be reported "
     "until a regulatory steward resolves it.",
     {"Counterparty": [], "Mapping": []}, ["mapsFrom", "hasInternalType", "basedOn"]),
    ("ReportableCategoriesOnly", "reporting",
     "A ReturnLine must be reported under an IfrcCategory whose is_reportable is true. Category B (ifrc:CAT_B) "
     "is a grouping term; its sub-categories B1, B2 and B5 are the reportable categories.",
     {"IfrcCategory": ["is_reportable", "parent_category_key"], "ReturnLine": []}, ["reportedUnder"]),
    ("LineMatchesItsMapping", "reporting",
     "The IfrcCategory a ReturnLine is reportedUnder must be the target category of the Mapping the line is "
     "basedOn. A mismatch means the line was misclassified.",
     {"ReturnLine": ["category_key", "mapping_key"], "Mapping": ["target_category_key"]},
     ["reportedUnder", "basedOn", "mapsTo"]),
    ("ExposureInCadMillions", "reporting",
     "exposure_amount on a ReturnLine is in CAD millions. The total exposure of an IfrcCategory for a Submission "
     "is the sum of exposure_amount over the ReturnLines reportedUnder that category and filedIn that Submission.",
     {"ReturnLine": ["exposure_amount", "currency"], "Submission": []}, ["reportedUnder", "filedIn"]),
]
TYPES = {"string": "string", "bigint": "int64", "int": "int64", "boolean": "boolean",
         "date": "dateTime", "timestamp": "dateTime", "double": "double"}


def ont_type(spark_type):
    return "decimal" if spark_type.startswith("decimal") else TYPES[spark_type]

# MARKDOWN ********************

# ## Generate the ontology definition (TMDL) from the live Delta schemas

# CELL ********************

pinned = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
annotations = [("ONT_WorkspaceId", WS), ("ONT_ItemId", LH), ("ONT_ItemKind", "Lakehouse"),
               ("ONT_ItemName", LH_NAME), ("ONT_WorkspaceName", WS_NAME), ("ONT_SqlEndpoint", SQL_ENDPOINT),
               ("ONT_SqlDatabase", LH_NAME), ("ONT_PinnedAtUtc", pinned)]
parts, columns, sources, tables = {}, {}, {}, []


def table_tmdl(name, schema, table, cols):
    t = [f"table {name}", f"\tlineageTag: {tag('table', name)}", ""]
    for col, dt in cols:
        t += [f"\tcolumn {col}", f"\t\tdataType: {dt}", f"\t\tlineageTag: {tag('col', name, col)}",
              f"\t\tsourceColumn: {col}", ""]
    t += [f"\tpartition {name} = entity", "\t\tmode: directLake", "\t\tsource",
          f"\t\t\tentityName: {table}", f"\t\t\tschemaName: {schema}", "\t\t\texpressionSource: DatabaseQuery", ""]
    t += [line for k, v in annotations for line in (f"\t\tannotation {k} = {v}", "")]
    parts[f"tables/{name}.tmdl"] = "\n".join(t) + "\n"
    tables.append(name)


for name, schema, table, key, desc, synonyms in ENTITIES:
    cols = [(f.name, ont_type(f.dataType.simpleString())) for f in spark.table(f"{schema}.{table}").schema.fields]
    columns[name] = {c for c, _ in cols}
    sources[name] = (schema, table, cols)
    assert key in columns[name], f"{schema}.{table} has no key column {key}"
    table_tmdl(name, schema, table, cols)

    e = [f"/// {desc}", f"entity {name}", f"\tlineageTag: {tag('entity', name)}",
         f"\tbackingTable: {name}", f"\tkeyProperty: {key}", ""]
    for col, dt in cols:
        e += [f"\tproperty {col}", f"\t\tdataType: {dt}", f"\t\tlineageTag: {tag('prop', name, col)}", "",
              "\t\tbackingConfiguration", f"\t\t\tvalueColumn: {name}.{col}", ""]
    e += [line for s in synonyms for line in (f"\tsynonym '{s}'", "")]
    parts[f"entities/{name}.tmdl"] = "\n".join(e) + "\n"

joins, rels, seen = [], [], set()
for rname, fe, fc, te, tc, desc in RELATIONSHIPS:
    assert fc in columns[fe] and tc in columns[te], f"{rname}: missing join column"
    joins += [f"relationship {rname}_join"] + (["\tisActive: false"] if (fe, te) in seen else []) + [
        f"\tfromColumn: {fe}.{fc}", f"\ttoColumn: {te}.{tc}", ""]
    seen.add((fe, te))
    rels += [f"/// {desc}", f"entityRelationship {rname}", f"\tlabel: {rname}",
             f"\tlineageTag: {tag('rel', rname)}", f"\tfromEntity: {fe}", f"\ttoEntity: {te}", "",
             "\tbackingConfiguration", f"\t\trelationship: {rname}_join", ""]
parts["relationships.tmdl"] = "\n".join(joins) + "\n"
parts["entityRelationships.tmdl"] = "\n".join(rels) + "\n"

rel_names = {r[0] for r in RELATIONSHIPS}
for rname, category, statement, entities, relationships in RULES:
    r = [f"rule {rname}", f"\tlineageTag: {tag('rule', rname)}", f"\tstatement: {statement}", ""]
    for entity, props in entities.items():
        assert set(props) <= columns[entity], f"rule {rname}: unknown property on {entity}"
        r += [f"\truleReferencedEntity {entity}", f"\t\tpropertyScope: {'specific' if props else 'none'}", ""]
        r += [line for p in props for line in (f"\t\truleReferencedProperty {p}", "")]
    assert set(relationships) <= rel_names, f"rule {rname}: unknown relationship"
    r += [line for rel in relationships for line in (f"\truleReferencedRelationship {rel}", "")]
    r += [f"\tannotation category = {category}", ""]
    parts[f"rules/{rname}.tmdl"] = "\n".join(r) + "\n"
parts["expressions.tmdl"] = (
    "expression DatabaseQuery =\n\t\tlet\n\t\t    Source = AzureStorage.DataLake("
    f"\"https://onelake.dfs.fabric.microsoft.com/{WS}/{LH}\", [HierarchicalNavigation=true])\n"
    f"\t\tin\n\t\t    Source\n\tlineageTag: {tag('expr', 'DatabaseQuery')}\n\n")
names = [e[0] for e in ENTITIES]
parts["model.tmdl"] = ("model Model\n\n" + "".join(f"ref table {n}\n" for n in tables) + "\n"
                       + "".join(f"ref entity {n}\n" for n in names) + "\nref namespace default\n\n"
                       + "".join(f"ref rule {r[0]}\n" for r in RULES) + "\n")
parts["database.tmdl"] = "database\n\tcompatibilityLevel: 1000000\n\n"
parts["namespaces/default.tmdl"] = "namespace default\n\tlineageTag: default\n\n"
print(parts["entities/Mapping.tmdl"])

# MARKDOWN ********************

# ## Create or update the ontology (Fabric REST via sempy)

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


def find_ontology():
    items = client.get(f"v1/workspaces/{WS}/items?type=Ontology", headers=SKILL).json()["value"]
    return next((i["id"] for i in items if i["displayName"] == ONTOLOGY_NAME), None)


def folder_id():
    folders = client.get(f"v1/workspaces/{WS}/folders", headers=SKILL).json()["value"]
    return next((x["id"] for x in folders if x["displayName"] == FOLDER), None)


definition = {"parts": [{"path": p, "payload": base64.b64encode(t.encode()).decode(), "payloadType": "InlineBase64"}
                        for p, t in parts.items()]}
ontology_id = find_ontology()
if ontology_id:
    wait(client.post(f"v1/workspaces/{WS}/items/{ontology_id}/updateDefinition",
                     json={"definition": definition}, headers=SKILL))
    print(f"Updated {ONTOLOGY_NAME} ({ontology_id})")
else:
    body = {"displayName": ONTOLOGY_NAME, "type": "Ontology", "definition": definition, "folderId": folder_id(),
            "description": "IFRC PoC: links the controlled vocabulary (vocab) to the gold return (gold)."}
    wait(client.post(f"v1/workspaces/{WS}/items", json=body, headers=SKILL))
    ontology_id = find_ontology()
    print(f"Created {ONTOLOGY_NAME} ({ontology_id})")

# MARKDOWN ********************

# ## Read back the saved definition

# CELL ********************

r = client.post(f"v1/workspaces/{WS}/items/{ontology_id}/getDefinition", headers=SKILL)
if r.status_code == 202:
    location = "v1/" + r.headers["Location"].split("/v1/", 1)[1]
    while client.get(location, headers=SKILL).json().get("status") not in ("Succeeded", "Failed"):
        time.sleep(3)
    r = client.get(location + "/result", headers=SKILL)
saved = {p["path"] for p in r.json()["definition"]["parts"]}
missing = set(parts) - saved
assert not missing, f"Parts not saved: {missing}"
print(f"{ONTOLOGY_NAME}: {len(ENTITIES)} entity types, {len(RELATIONSHIPS)} relationship types, "
      f"{len(RULES)} rules saved.")
print("Next: open the ontology in Fabric and select 'Manage graph' to populate the graph.")

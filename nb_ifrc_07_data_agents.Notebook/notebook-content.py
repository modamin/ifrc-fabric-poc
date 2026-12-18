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

# # IFRC PoC - 07 Data agent
# 
# Creates (or updates) the Fabric data agent `da_ifrc` with two sources:
# 
# - ontology `on_ifrc`: "what and why" (classification, mappings, rules), queried through the
#   ontology's lakehouse bindings (SQL over `vocab`/`gold`);
# - semantic model `sm_ifrc`: "how much" (exposure, counts), queried with DAX.
# 
# The agent is saved as draft and published. The only non-Spark code is the Fabric REST call (via
# `sempy`) that reads the ontology/model definitions and saves the agent.

# CELL ********************

import base64, json, re, time, uuid
import sempy.fabric as fabric

SKILL = {"x-ms-fabric-skill": "ontology-cli"}
WS = fabric.get_workspace_id()
client = fabric.FabricRestClient()
FOLDER = "IFRC Ontology PoC"
SEMANTIC_MODEL = "sm_ifrc"
NS = uuid.UUID("7d4e2f19-3c6a-4b85-a1d2-9e0f3b5c7a24")
SCHEMA = "https://developer.microsoft.com/json-schemas/fabric/item/dataAgent/definition"


def tag(*parts):
    return str(uuid.uuid5(NS, "|".join(parts)))


def wait(response):
    """Follow a Fabric long-running operation to completion and return the final response."""
    if response.status_code not in (200, 201, 202):
        raise RuntimeError(f"{response.status_code}: {response.text}")
    if response.status_code != 202:
        return response
    location = "v1/" + response.headers["Location"].split("/v1/", 1)[1]
    while True:
        time.sleep(int(response.headers.get("Retry-After", 3)))
        state = client.get(location, headers=SKILL).json()
        if state.get("status") in ("Succeeded", "Failed"):
            if state["status"] == "Failed":
                raise RuntimeError(json.dumps(state))
            result = client.get(location + "/result", headers=SKILL)
            return result if result.status_code == 200 else response


def item_id(item_type, name):
    items = client.get(f"v1/workspaces/{WS}/items?type={item_type}", headers=SKILL).json()["value"]
    return next((i["id"] for i in items if i["displayName"] == name), None)


def get_definition(item, fmt=""):
    r = wait(client.post(f"v1/workspaces/{WS}/items/{item}/getDefinition{fmt}", headers=SKILL))
    return {p["path"]: base64.b64decode(p["payload"]).decode().replace("\r\n", "\n")
            for p in r.json()["definition"]["parts"]}

# MARKDOWN ********************

# ## Source elements
# Ontology sources list their entity types; the semantic model source lists its tables, columns and measures.

# CELL ********************

def ontology_source(name):
    oid = item_id("Ontology", name)
    assert oid, f"{name} not found; run notebooks 05/06 first"
    elements = []
    for path, text in sorted(get_definition(oid).items()):
        if path.startswith("entities/"):
            entity = re.search(r"^entity (\w+)", text, re.M).group(1)
            desc = " ".join(re.findall(r"^/// (.*)$", text, re.M))
            elements.append({"id": entity, "is_selected": True, "display_name": entity,
                             "type": "ontology.entity", "description": desc, "children": []})
    body = {"$schema": f"{SCHEMA}/ontology/1.0.0/schema.json", "artifactId": oid, "workspaceId": WS,
            "displayName": name, "elements": elements, "entitiesWithUserAuthoredDescriptions": []}
    return {f"ontologies/{name}/ontology.json": body}


def semantic_model_source(name, description, instructions):
    sm = item_id("SemanticModel", name)
    assert sm, f"{name} not found; run notebook 04 first"
    tables = []
    for path, text in sorted(get_definition(sm, "?format=TMDL").items()):
        if not path.startswith("definition/tables/"):
            continue
        table = re.search(r"^table (.+)$", text, re.M).group(1).strip("'")
        children = []
        for kind, obj in re.findall(r"^\t(column|measure) ('[^']+'|\w+)", text, re.M):
            obj = obj.strip("'")
            children.append({"id": tag(table, kind, obj), "is_selected": True, "display_name": obj,
                             "type": f"semantic_model.{kind}", "children": []})
        tables.append({"id": tag(table), "is_selected": True, "display_name": table,
                       "type": "semantic_model.table", "children": children})
    body = {"$schema": f"{SCHEMA}/dataSource/1.0.0/schema.json", "artifactId": sm, "workspaceId": WS, "displayName": name,
            "type": "semantic_model", "userDescription": description, "dataSourceInstructions": instructions,
            "elements": tables}
    return {f"semantic-model-{name}/datasource.json": body}

# MARKDOWN ********************

# ## Agent instructions

# CELL ********************

COMMON = (
    "You answer questions about Northbridge Bank's IFRC Category B counterparty return (Q1 2026).\n"
    "- Classification questions (what IFRC category is a counterparty reported under, and why): use the "
    "ontology. Follow ReturnLine -reportsOn-> Counterparty, ReturnLine -reportedUnder-> IfrcCategory and "
    "ReturnLine -basedOn-> Mapping -mapsFrom-> InternalType. Always name the mapping (mapping_id), its match "
    "type and, for a narrowMatch, the condition (condition_field = condition_value) that made it apply.\n"
    "- Follow the ontology's business rules: only approved mappings justify a category; report under B1, B2 "
    "or B5, never the CAT_B grouping; exposure is in CAD millions.\n"
    "- Identify counterparties by cp_id (for example 4471, 8802, 8803).\n")
AGENTS = {
    "da_ifrc": {
        "description": "IFRC IFRC PoC: ontology on_ifrc (lakehouse-bound, graph) plus semantic model sm_ifrc.",
        "instructions": COMMON + (
            "- Amounts and counts (total exposure by category, number of counterparties, number of lines): use the "
            f"semantic model {SEMANTIC_MODEL} and its measures Total Exposure, Counterparty Count and Line Count.\n"),
        "sources": lambda: {**ontology_source("on_ifrc"), **semantic_model_source(
            SEMANTIC_MODEL,
            "The IFRC Category B return as reported: exposure by IFRC category, counterparty and submission.",
            "Use the Total Exposure measure for exposure amounts (CAD millions).")},
    },
}

# MARKDOWN ********************

# ## Create or update the agent (draft + published)

# CELL ********************

folders = client.get(f"v1/workspaces/{WS}/folders", headers=SKILL).json()["value"]
folder = next((x["id"] for x in folders if x["displayName"] == FOLDER), None)


def encode(obj):
    return base64.b64encode(json.dumps(obj, indent=2).encode()).decode()


for name, agent in AGENTS.items():
    sources = agent["sources"]()
    stage = {"$schema": f"{SCHEMA}/stageConfiguration/1.0.0/schema.json", "aiInstructions": agent["instructions"]}
    files = {"Files/Config/data_agent.json": {"$schema": f"{SCHEMA}/dataAgent/2.1.0/schema.json"},
             "Files/Config/publish_info.json": {"$schema": f"{SCHEMA}/publishInfo/1.0.0/schema.json",
                                                "description": agent["description"]}}
    for stage_name in ("draft", "published"):
        files[f"Files/Config/{stage_name}/stage_config.json"] = stage
        files.update({f"Files/Config/{stage_name}/{p}": body for p, body in sources.items()})
    definition = {"parts": [{"path": p, "payload": encode(b), "payloadType": "InlineBase64"} for p, b in files.items()]}
    agent_id = item_id("DataAgent", name)
    if agent_id:
        wait(client.post(f"v1/workspaces/{WS}/items/{agent_id}/updateDefinition",
                         json={"definition": definition}, headers=SKILL))
        print(f"Updated {name} ({agent_id})")
    else:
        body = {"displayName": name, "type": "DataAgent", "definition": definition, "folderId": folder,
                "description": agent["description"]}
        wait(client.post(f"v1/workspaces/{WS}/items", json=body, headers=SKILL))
        agent_id = item_id("DataAgent", name)
        print(f"Created {name} ({agent_id})")
    saved = set(get_definition(agent_id))
    missing = set(files) - saved
    assert not missing, f"{name}: parts not saved: {missing}"
    print(f"  sources: {sorted(sources)}")

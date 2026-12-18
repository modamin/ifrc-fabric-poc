# IFRC ontology PoC (Fabric IQ)

A proof of concept showing what a Fabric IQ **ontology** adds on top of a lakehouse and a semantic
model. All names and numbers are fictional: *Northbridge Bank* files the IFRC **Category B
counterparty return** and must explain, for any counterparty, which IFRC category it is reported
under and why.

| Question | Expected answer |
|---|---|
| **Q1** Counterparty 4471 is classified internally as Type 3. What IFRC category do we report it under? | **B1 Non-bank lender**, via approved mapping **MAP-03** (exactMatch), parent Category B |
| **Q2** Counterparty 8802 could map to two IFRC categories. Which applies and what determines that? | **B5 Platform lender**, via **MAP-08-B5**, because its `licence = platform`. The alternative MAP-08-B1 applies only to `licence = lending` (see 8803 Aspen Lending → B1) |

The semantic model answers *how much* (Total Exposure = 215); the ontology answers *what and why*
(which mapping, which condition, which rule). The data agent combines both.

## What gets built

Everything lives at the top level of workspace **`ifrc-ontology-poc-1`**.

| Item | Type | Built by | Purpose |
|---|---|---|---|
| `lh_ifrc` | Lakehouse (schemas enabled) | deploy script | `vocab` schema (meaning) and `gold` schema (numbers) |
| `nb_ifrc_00_setup` | Notebook | deploy script | Runs every step below in order, optionally after a reset |
| `nb_ifrc_01_vocabulary` | Notebook | | Writes `vocab`: vocabularies, internal types, IFRC categories, mappings |
| `nb_ifrc_02_gold_star` | Notebook | | Writes `gold`: the return as a star; category and mapping dims derived from `vocab` |
| `nb_ifrc_03_validate` | Notebook | | Checks every return line is explained by one approved, condition-matching mapping; conformed keys; total 215 |
| `nb_ifrc_04_semantic_model` | Notebook | | Creates/updates `sm_ifrc`, refreshes it and tests DAX |
| `nb_ifrc_05_ontology` | Notebook | | Creates/updates `on_ifrc` (entities, relationships, bindings, 7 business rules) |
| `nb_ifrc_07_data_agents` | Notebook | | Creates/updates and publishes `da_ifrc` |
| `nb_ifrc_08_publish_vocab` | Notebook | vocab app | Publishes vocabulary changes made in the app (see below) |
| `sm_ifrc` | Semantic model | nb 04 | Direct Lake over `gold`; measures in a separate `_Measures` table |
| `on_ifrc` | Ontology | nb 05 | Binds `vocab` + `gold` and turns shared keys into named relationships |
| `da_ifrc` | Data agent | nb 07 | Sources: `on_ifrc` + `sm_ifrc` |
| `ifrc-vocab-app` | Fabric App (Rayfin) | `vocab-app/` | Vocabulary steward UI: view, edit and publish mappings |

```
lh_ifrc
├── vocab   vocabulary, internal_type, ifrc_category, mapping, publish_log   ← nb 01 / nb 08
└── gold    fact_return_line, dim_counterparty, dim_ifrc_category,
            dim_mapping, dim_submission, dim_date                            ← nb 02

sm_ifrc   Direct Lake model over gold          "how much?"
on_ifrc   ontology over vocab + gold           "what and why?"  (graph)
da_ifrc   data agent over on_ifrc + sm_ifrc    natural-language Q&A
```

The two schemas share conformed keys (`category_key`, `mapping_key`, `internal_type_id`). The
semantic model only sees `gold`; the ontology binds both and turns those keys into relationships
(`ReturnLine -reportedUnder-> IfrcCategory`, `ReturnLine -basedOn-> Mapping -mapsFrom-> InternalType`),
so the *reason* for a number is navigable. The category hierarchy (`parent_category_key`) stays in
the data only: ontologies can't yet bind a self-relationship to data.

## Prerequisites

- A Fabric capacity (the PoC uses F8 `aminfabric0`) that is **running**, and a workspace on it where
  you are Admin or Member. Fabric IQ ontology and data agents must be enabled for the tenant.
- Python 3.10+ and the Azure CLI, signed in to the tenant: `az login --tenant <tenant-id>`.
- Node.js 20+ for the vocab app (only if you redeploy it).

## Run it

### 1. Deploy the lakehouse and notebooks (local)

```powershell
cd C:\code\ifrc-ontology-poc\q1q2
python deploy_q1q2.py --config deployment.ifrc-ontology-poc-1.json deploy
```

Idempotent: it creates the lakehouse if needed and creates or updates every notebook from
`notebooks/nb_q1q2_*.py`. Item IDs are recorded in the config file.

To target another workspace, create a new config:

```powershell
python deploy_q1q2.py --config deployment.<name>.json --workspace <workspace-id> --rename deploy
```

(`--rename` drops `q1q2` from item names and keeps items at the workspace top level; it is saved in
the config.)

### 2. Build everything

Either open **`nb_ifrc_00_setup`** in Fabric and select **Run all**, or start it from your machine:

```powershell
python deploy_q1q2.py --config deployment.ifrc-ontology-poc-1.json run --only 00
python deploy_q1q2.py --config deployment.ifrc-ontology-poc-1.json run --only 00 --param reset=data
```

It runs 01 → 02 → 03 → 04 → 05 → 07 (about 10–15 minutes). The `reset` parameter:

| `reset` | Effect |
|---|---|
| `none` (default) | Reruns every step. All steps are create-or-update, so this is always safe. |
| `data` | First drops every table in `vocab` and `gold`, then reloads the seed vocabulary. **Discards vocabulary changes published from the app.** |
| `all` | `data`, plus deletes `da_ifrc`, `on_ifrc` and `sm_ifrc` so they are recreated from scratch. |

To rerun one step: `python deploy_q1q2.py --config deployment.ifrc-ontology-poc-1.json run --only 05`.

### 3. Initialise the ontology graph (first build and after `reset=all`)

Open `on_ifrc` in the portal and select **Manage graph** once. Until then, graph refreshes end as
*Cancelled*. Later refreshes (from nb 08) work without this step.

### 4. Ask the data agent

Open `da_ifrc` and ask, for example:

- *Counterparty 4471 is classified internally as Type 3. What IFRC category do we report it under?*
- *Counterparty 8802 could map to two IFRC categories. Which applies and why?*
- *What is the total exposure by IFRC category?*

### 5. (Optional) Manage the vocabulary in the app

`ifrc-vocab-app` shows the vocabulary currently published in `lh_ifrc`. A steward can add, edit
and remove mappings (and propose new ones), then select **Publish**. Publishing starts
`nb_ifrc_08_publish_vocab`, which:

1. validates the payload (approved mappings only, every reference resolves);
2. overwrites `vocab.internal_type`, `vocab.ifrc_category` and `vocab.mapping`, keeping existing keys stable;
3. re-derives the gold dimensions and reclassifies every return line;
4. appends an audit row to `vocab.publish_log`;
5. refreshes `sm_ifrc` and the `on_ifrc` graph, so the agent answers with the new mappings.

Running nb 08 by hand does nothing ("Nothing to publish"); it needs the app's payload.

To redeploy the app (Rayfin):

```powershell
cd C:\code\ifrc-ontology-poc\vocab-app
npm install
npm run rayfin:up        # active deployment: ifrc-ontology-poc-1 (see rayfin/.deployments.json)
```

The workspace, lakehouse and nb 08 IDs are set at the top of
`packages/functions/src/function_app.ts`; update them when deploying to a different workspace.

### 6. Clean up

Pause the capacity when you are done.

## Business rules

Notebook 05 saves seven natural-language rules on the ontology, linked to the entities, properties
and relationships they depend on. The agent reads them; Fabric doesn't execute them. The data says
*what* maps where; the rules say *how to read it*.

| Rule | Category | Supports |
|---|---|---|
| ApprovedMappingsOnly | governance | Only approved mappings justify a category (Q1, Q2) |
| ExactMatchApplies | classification | exactMatch applies to every counterparty of the type (Q1) |
| NarrowMatchCondition | classification | narrowMatch applies only when `condition_field` = `condition_value` (Q2) |
| SingleApplicableMapping | guardrail | Zero or several applicable mappings means unresolved, so don't report |
| ReportableCategoriesOnly | reporting | Report under B1, B2 or B5, never the CAT_B grouping |
| LineMatchesItsMapping | reporting | A line's category must equal its mapping's target |
| ExposureInCadMillions | reporting | Units, and how category totals are summed |

## Seed data

| line | counterparty | internal type | licence | mapping | category | exposure |
|---|---|---|---|---|---|---|
| L-001 | 4471 Maple Leasing | T3 | leasing | MAP-03 | B1 | 70 |
| L-002 | 5120 Maple Credit | T3 | credit | MAP-03 | B1 | 30 |
| L-003 | 6230 Cedar Credit Fund | T4 | fund | MAP-04 | B2 | 50 |
| L-004 | 8802 Birch Platform | T8 | platform | MAP-08-B5 | B5 | 40 |
| L-005 | 8803 Aspen Lending | T8 | lending | MAP-08-B1 | B1 | 25 |

Totals: B1 125, B2 50, B5 40, Category B 215 (CAD millions).

## Repository layout (this folder)

| Path | Contents |
|---|---|
| `notebooks/nb_q1q2_*.py` | Notebook sources (percent format). Deployed as `nb_ifrc_*`; `q1q2` in names and content is stripped at deploy time |
| `deploy_q1q2.py` | Local deploy/run CLI (Azure CLI token, Fabric REST); no data logic |
| `fabric_client.py` | Small Fabric REST helper (paging, long-running operations) |
| `deployment.ifrc-ontology-poc-1.json` | Item IDs for `ifrc-ontology-poc-1` |
| `deployment.json` | Item IDs for the original workspace (`q1q2` names, folder `03 - Q1Q2 PoC`) |

## Troubleshooting

| Symptom | Fix |
|---|---|
| Graph refresh ends *Cancelled* | Open `on_ifrc` → **Manage graph** once (step 3) |
| `run` fails with `System_Cancelled_Session_Statements_Failed` | Open the notebook's run in the Monitor hub to see the failing cell |
| `401` / `403` from the deploy script | `az login --tenant <tenant-id>`; you need Member or Admin on the workspace |
| Capacity errors / jobs never start | Resume the capacity |
| Agent answers with old mappings after a publish | Check the nb 08 run completed; the graph refresh runs at its end |
